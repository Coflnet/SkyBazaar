using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Cassandra;
using Coflnet.Sky.SkyBazaar.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using StackExchange.Redis;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

/// <summary>One of <paramref name="Count"/> equal slices of the Murmur3 token ring: (Start, End], the first one includes its start.</summary>
internal readonly record struct LegacyTokenRange(int Index, int Count)
{
    public long Start => Bound(Index);
    public long End => Index == Count - 1 ? long.MaxValue : Bound(Index + 1);

    private long Bound(int index) => (long)(long.MinValue + ((Int128)1 << 64) * index / Count);

    /// <summary>Lists the partition keys of the slice; binds <see cref="Start"/> and <see cref="End"/>.</summary>
    public string PartitionQuery(string table)
        => $"SELECT DISTINCT productid, quaterid FROM {table} WHERE token(productid, quaterid) {(Index == 0 ? ">=" : ">")} ? AND token(productid, quaterid) <= ? BYPASS CACHE";
}

/// <summary>What an audit is about: exactly this table (its id changes when it is recreated), this archive and this reader retention window.</summary>
internal sealed record LegacyAuditTarget(Guid? TableId, string ArchiveLocation, int RetentionHotDays);

/// <summary>
/// Progress of the audit; the same document with <see cref="Completed"/> set is the marker the drop gate requires.
/// Every field has to be present and known when it is read, a document of another shape is no proof.
/// </summary>
[JsonObject(ItemRequired = Required.Always)]
internal sealed class LegacyAuditState
{
    /// <summary>Bump when the audit checks something else than before; older progress and markers are ignored then.</summary>
    internal const int CurrentVersion = 4;
    private static readonly JsonSerializerSettings strict = new() { MissingMemberHandling = MissingMemberHandling.Error };

    public int Version { get; set; }
    public Guid TableId { get; set; }
    public string ArchiveLocation { get; set; }
    public int RetentionHotDays { get; set; }
    public string BlobVersionDigest { get; set; } = "";
    public DateTime Started { get; set; }
    [JsonProperty(Required = Required.AllowNull)]
    public DateTime? Completed { get; set; }
    public int Pass { get; set; } = 1;
    /// <summary>Number of token ranges the ring was cut into.</summary>
    public int RangeCount { get; set; }
    /// <summary>Token ranges whose rows are all archived.</summary>
    public List<int> CleanRanges { get; set; } = new();
    /// <summary>Token ranges of this pass with an error or an unresolved row; scanned again in the next pass.</summary>
    public List<int> FailedRanges { get; set; } = new();
    /// <summary>Partitions and rows of the clean ranges.</summary>
    public long Partitions { get; set; }
    public long Rows { get; set; }
    /// <summary>Rows the audit had to add to the archive and the blobs it changed for them.</summary>
    public long AddedRows { get; set; }
    public long RepairedBuckets { get; set; }
    /// <summary>Distinct blobs of the clean ranges; as many versions have to be recorded under <see cref="LegacyTableAudit.BlobsKey"/>.</summary>
    public long Blobs { get; set; }
    /// <summary>Rows that could not be archived and failed reads or writes of the current pass.</summary>
    public long Unresolved { get; set; }
    public long Errors { get; set; }

    public static LegacyAuditState Start(LegacyAuditTarget target) => new()
    {
        Version = CurrentVersion, TableId = target.TableId.Value, ArchiveLocation = target.ArchiveLocation, RetentionHotDays = target.RetentionHotDays,
        RangeCount = LegacyTableAudit.RangeCount, Started = DateTime.UtcNow
    };

    [JsonIgnore]
    public int OpenRanges => RangeCount - CleanRanges.Count;

    /// <summary>The next range neither clean nor failed in this pass, -1 at the end of the pass.</summary>
    public int NextRange()
    {
        var seen = CleanRanges.Concat(FailedRanges).ToHashSet();
        return Enumerable.Range(0, RangeCount).Where(i => !seen.Contains(i)).DefaultIfEmpty(-1).First();
    }

    public bool IsAbout(LegacyAuditTarget target) => Version == CurrentVersion && RangeCount == LegacyTableAudit.RangeCount
        && TableId == target.TableId && !string.IsNullOrEmpty(ArchiveLocation) && ArchiveLocation == target.ArchiveLocation && RetentionHotDays == target.RetentionHotDays;

    /// <summary>True if every range of the ring was found completely archived.</summary>
    [JsonIgnore]
    public bool IsComplete => Completed != null && !string.IsNullOrEmpty(BlobVersionDigest) && Blobs > 0 && Partitions > 0 && Rows >= Partitions && FailedRanges.Count == 0 && Unresolved == 0 && Errors == 0
        && CleanRanges.Order().SequenceEqual(Enumerable.Range(0, RangeCount));

    /// <summary>Parses a stored document; null if there is none, or if a field is missing or unknown.</summary>
    public static LegacyAuditState Parse(string json)
    {
        try
        {
            return string.IsNullOrEmpty(json) ? null : JsonConvert.DeserializeObject<LegacyAuditState>(json, strict);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    public string Serialise() => JsonConvert.SerializeObject(this);
}

/// <summary>
/// Proves that the R2 archive holds everything of the legacy table <c>QuickStatusMin</c> before it may be dropped. It lists the
/// partitions that really exist (token-range scan, so delisted products and data behind long gaps are included) and requires each
/// row in the blob of its 30-day bucket, with the exact timestamp and all values. Missing rows are added
/// (<see cref="ArchiveBlobMerger"/>), different values for the same time stay unresolved. It never writes to Scylla.
/// Runs in the idle time between archive sweeps. After every token range the progress is saved in Redis (<see cref="StateKey"/>);
/// <see cref="CompleteKey"/> is only written when all ranges were clean.
/// Off by default (<c>HISTORY_ARCHIVE:LEGACY_AUDIT_ENABLED</c>).
/// </summary>
internal class LegacyTableAudit
{
    internal const string StateKey = "bazaar_archive:legacy_audit:state";
    internal const string CompleteKey = "bazaar_archive:legacy_audit:complete";
    /// <summary>Hash of every audited blob ("product:bucket") and the version that was verified to hold all legacy rows of its bucket.</summary>
    internal const string BlobsKey = "bazaar_archive:legacy_audit:blobs";
    internal const int RangeCount = 1024;
    private const int ParallelVersionChecks = 16;
    private const int MaxErrorRangesInARow = 3;

    private readonly BazaarService bazaar;
    private readonly IBlobHistoryStore blobStore;
    private readonly IConnectionMultiplexer redis;
    private readonly ILogger logger;
    private readonly bool enabled;
    private readonly int partitionPauseMs;

    private static readonly Prometheus.Counter auditedRows = Prometheus.Metrics.CreateCounter("sky_bazaar_legacy_audit_rows", "Rows of QuickStatusMin compared with the archive by result",
        new Prometheus.CounterConfiguration { LabelNames = new[] { "result" } });
    private static readonly Prometheus.Counter auditedPartitions = Prometheus.Metrics.CreateCounter("sky_bazaar_legacy_audit_partitions", "Partitions of QuickStatusMin compared with the archive");
    private static readonly Prometheus.Counter repairedBuckets = Prometheus.Metrics.CreateCounter("sky_bazaar_legacy_audit_repaired_buckets", "Archive blobs the audit completed with legacy rows");
    private static readonly Prometheus.Counter auditErrors = Prometheus.Metrics.CreateCounter("sky_bazaar_legacy_audit_errors", "Reads, writes or verifications that failed during the audit");
    private static readonly Prometheus.Gauge rangesOpen = Prometheus.Metrics.CreateGauge("sky_bazaar_legacy_audit_ranges_open", "Token ranges of QuickStatusMin not yet proven to be archived");
    private static readonly Prometheus.Gauge completeTimestamp = Prometheus.Metrics.CreateGauge("sky_bazaar_legacy_audit_complete_timestamp", "Unix time the audit proved the archive complete (0 = not proven)");

    public LegacyTableAudit(BazaarService bazaar, IBlobHistoryStore blobStore, IConnectionMultiplexer redis, IConfiguration config, ILogger logger)
    {
        this.bazaar = bazaar;
        this.blobStore = blobStore;
        this.redis = redis;
        this.logger = logger;
        enabled = bool.TryParse(config["HISTORY_ARCHIVE:LEGACY_AUDIT_ENABLED"], out var on) && on;
        partitionPauseMs = int.TryParse(config["HISTORY_ARCHIVE:LEGACY_AUDIT_PARTITION_PAUSE_MS"], out var pause) ? Math.Max(0, pause) : 500;
    }

    /// <summary>The stored completion marker if it proves that this archive holds everything of this table, otherwise null.</summary>
    internal static async Task<LegacyAuditState> ReadProofAsync(IDatabase db, LegacyAuditTarget target)
    {
        var marker = LegacyAuditState.Parse(await db.StringGetAsync(CompleteKey).ConfigureAwait(false));
        return target.TableId != null && marker?.IsAbout(target) == true && marker.IsComplete ? marker : null;
    }

    /// <summary>
    /// Compares every audited blob with the version that was verified. Another version can come from an instance that does not know
    /// the merge rules (an older image, during a rollout or after a rollback) and may lack audited rows. Null if nothing changed, otherwise the reason.
    /// </summary>
    internal static async Task<string> FindChangedBlobsAsync(IDatabase db, IBlobHistoryStore store, LegacyAuditState proof, CancellationToken ct)
    {
        var audited = await db.HashGetAllAsync(BlobsKey).ConfigureAwait(false);
        if (audited.Length != proof.Blobs)
            return $"{audited.Length} instead of {proof.Blobs} audited blob versions are recorded";
        if (Digest(audited) != proof.BlobVersionDigest)
            return "the recorded blob versions do not match the audit marker";
        var changed = new ConcurrentQueue<string>();
        await Parallel.ForEachAsync(audited, new ParallelOptions { MaxDegreeOfParallelism = ParallelVersionChecks, CancellationToken = ct }, async (blob, token) =>
        {
            var name = blob.Name.ToString();
            var separator = name.LastIndexOf(':');
            if (await store.ReadETagAsync(name[..separator], int.Parse(name[(separator + 1)..]), token).ConfigureAwait(false) != blob.Value)
                changed.Enqueue(name);
        }).ConfigureAwait(false);
        if (!changed.IsEmpty)
            return $"{changed.Count} of {audited.Length} audited blobs were changed since, for example {changed.First()}";
        return await db.StringGetAsync(CompleteKey).ConfigureAwait(false) == proof.Serialise()
            ? null : "the completion marker changed during the check";
    }

    internal static string Digest(HashEntry[] versions) => Convert.ToHexString(SHA256.HashData(
        System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(versions.OrderBy(entry => entry.Name.ToString(), StringComparer.Ordinal)
            .Select(entry => new[] { entry.Name.ToString(), entry.Value.ToString() }))));

    /// <summary>Audits token ranges until <paramref name="until"/>, continuing where the last call or process stopped.</summary>
    internal async Task RunAsync(DateTime until, CancellationToken ct)
    {
        if (!enabled)
            return;
        var target = new LegacyAuditTarget(await bazaar.GetLegacyTableIdAsync().ConfigureAwait(false), blobStore.Location, bazaar.RetentionHotDays);
        if (target.TableId == null)
        {
            logger.LogInformation("Legacy audit skipped: the legacy table is gone or its schema can not be read");
            return;
        }
        var db = redis.GetDatabase();
        var done = LegacyAuditState.Parse(await db.StringGetAsync(CompleteKey).ConfigureAwait(false));
        if (done?.IsAbout(target) == true && done.IsComplete)
        {
            ReportCompletion(done);
            return;
        }

        var state = LegacyAuditState.Parse(await db.StringGetAsync(StateKey).ConfigureAwait(false));
        if (state?.IsAbout(target) != true)
        {
            state = LegacyAuditState.Start(target);
            await db.KeyDeleteAsync(new RedisKey[] { CompleteKey, StateKey, BlobsKey }).ConfigureAwait(false);
            completeTimestamp.Set(0);
        }
        await ScanAsync(db, state, until, ct).ConfigureAwait(false);
        if (state.NextRange() < 0)
            await FinishPassAsync(db, state).ConfigureAwait(false);
        else
            LogSummary("paused", state);
    }

    private async Task ScanAsync(IDatabase db, LegacyAuditState state, DateTime until, CancellationToken ct)
    {
        var errorRangesInARow = 0;
        for (var range = state.NextRange(); range >= 0 && errorRangesInARow < MaxErrorRangesInARow && DateTime.UtcNow < until; range = state.NextRange())
        {
            var errorsBefore = state.Errors;
            await AuditRangeAsync(range, state, ct).ConfigureAwait(false);
            errorRangesInARow = state.Errors > errorsBefore ? errorRangesInARow + 1 : 0;
            rangesOpen.Set(state.OpenRanges);
            await SaveStateAsync(db, state).ConfigureAwait(false);
        }
    }

    private static Task SaveStateAsync(IDatabase db, LegacyAuditState state) => db.StringSetAsync(StateKey, state.Serialise());

    /// <summary>Marks the audit complete, or lets the next pass (after the next sweep) scan the failed ranges again.</summary>
    private async Task FinishPassAsync(IDatabase db, LegacyAuditState state)
    {
        if (state.FailedRanges.Count == 0)
        {
            var versions = await db.HashGetAllAsync(BlobsKey).ConfigureAwait(false);
            if (versions.Length != state.Blobs)
            {
                logger.LogError("Legacy audit: {Recorded} blob versions are recorded in {Key} but {Blobs} blobs were audited; marker withheld, starting over", versions.Length, BlobsKey, state.Blobs);
                await db.KeyDeleteAsync(StateKey).ConfigureAwait(false);
                return;
            }
            state.BlobVersionDigest = Digest(versions);
            state.Completed = DateTime.UtcNow;
            await db.StringSetAsync(CompleteKey, state.Serialise()).ConfigureAwait(false);
            await db.KeyDeleteAsync(StateKey).ConfigureAwait(false);
            LogSummary("complete", state);
            ReportCompletion(state);
            return;
        }
        LogSummary("pass finished with open ranges, marker withheld", state);
        state.FailedRanges.Clear();
        state.Unresolved = 0;
        state.Errors = 0;
        state.Pass++;
        await SaveStateAsync(db, state).ConfigureAwait(false);
    }

    private void ReportCompletion(LegacyAuditState state)
    {
        rangesOpen.Set(0);
        if (state.IsComplete)
            completeTimestamp.Set(new DateTimeOffset(state.Completed.Value).ToUnixTimeSeconds());
        else
            logger.LogWarning("Legacy audit finished with {Partitions} partitions, which is no proof for the drop", state.Partitions);
    }

    private void LogSummary(string status, LegacyAuditState s)
        => logger.LogInformation("Legacy audit {Status}: pass={Pass} table={Table} archive={Archive} rangesClean={Clean}/{Ranges} rangesFailed={Failed} partitions={Partitions} rows={Rows} addedRows={Added} repairedBuckets={Repaired} unresolved={Unresolved} errors={Errors}",
            status, s.Pass, s.TableId, s.ArchiveLocation, s.CleanRanges.Count, s.RangeCount, s.FailedRanges.Count, s.Partitions, s.Rows, s.AddedRows, s.RepairedBuckets, s.Unresolved, s.Errors);

    private async Task AuditRangeAsync(int index, LegacyAuditState state, CancellationToken ct)
    {
        var openBefore = state.Unresolved + state.Errors;
        var partitions = 0;
        var rows = 0L;
        var blobs = new HashSet<string>();
        try
        {
            foreach (var (product, quarter) in await ListPartitionsAsync(new LegacyTokenRange(index, RangeCount), ConsistencyLevel.All, ct).ConfigureAwait(false))
            {
                rows += await AuditPartitionAsync(product, quarter, state, blobs, ct).ConfigureAwait(false);
                partitions++;
            }
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            CountError(state);
            logger.LogWarning(ex, "Legacy audit: listing token range {Range} failed; retrying in the next pass", index);
        }

        if (state.Unresolved + state.Errors > openBefore)
        {
            state.FailedRanges.Add(index);
            return;
        }
        state.CleanRanges.Add(index);
        state.Partitions += partitions;
        state.Rows += rows;
        state.Blobs += blobs.Count;
    }

    private static void CountError(LegacyAuditState state)
    {
        state.Errors++;
        auditErrors.Inc();
    }

    /// <summary>
    /// Checks one partition and returns its row count. An error is counted and does not keep the rest of the range from being checked.
    /// Rows arrive in time order, so only one 30-day bucket of them is in memory.
    /// </summary>
    private async Task<long> AuditPartitionAsync(string product, short quarter, LegacyAuditState state, HashSet<string> blobs, CancellationToken ct)
    {
        var total = 0L;
        try
        {
            var bucketRows = new List<AggregatedQuickStatus>();
            await foreach (var row in StreamPartitionAsync(product, quarter, ConsistencyLevel.All, ct).ConfigureAwait(false))
            {
                if (bucketRows.Count > 0 && BucketOf(row) != BucketOf(bucketRows[0]))
                {
                    await AuditBucketAsync(product, bucketRows, state, blobs, ct).ConfigureAwait(false);
                    bucketRows = new();
                }
                bucketRows.Add(row);
                total++;
            }
            if (total == 0)
                throw new InvalidOperationException("The partition was listed but returned no rows");
            await AuditBucketAsync(product, bucketRows, state, blobs, ct).ConfigureAwait(false);
            auditedPartitions.Inc();
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            CountError(state);
            logger.LogWarning(ex, "Legacy audit: {Product} quarter {Quarter} failed; retrying in the next pass", product, quarter);
        }
        if (partitionPauseMs > 0)
            await Task.Delay(partitionPauseMs, ct).ConfigureAwait(false);
        return total;
    }

    private static int BucketOf(AggregatedQuickStatus row) => ArchivedMinuteBlock.GetBucketId(row.TimeStamp);

    /// <summary>Requires every row in the blob of its bucket and adds the missing ones.</summary>
    private async Task AuditBucketAsync(string product, List<AggregatedQuickStatus> rows, LegacyAuditState state, HashSet<string> blobs, CancellationToken ct)
    {
        var bucket = BucketOf(rows[0]);
        var now = DateTime.UtcNow;
        var coldCutoff = now.AddDays(-state.RetentionHotDays);
        if (ArchivedMinuteBlock.BucketEnd(bucket) > now || rows.Any(row => row.TimeStamp >= coldCutoff))
        {
            CountUnresolved(state, rows.Count);
            logger.LogWarning("Legacy audit: {Product} has {Rows} rows in bucket {Bucket}, which is still open or contains rows in the reader hot window", product, rows.Count, bucket);
            return;
        }
        var merge = await ArchiveBlobMerger.MergeAsync(blobStore, product, bucket, rows, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Read-back verification of bucket {bucket} failed");
        auditedRows.WithLabels("ok").Inc(rows.Count - merge.Added - merge.Conflicts.Count);
        auditedRows.WithLabels("added").Inc(merge.Added);
        if (merge.Added > 0)
        {
            state.AddedRows += merge.Added;
            state.RepairedBuckets++;
            repairedBuckets.Inc();
            logger.LogInformation("Legacy audit: added {Added} of {Rows} rows to {Product} bucket {Bucket}", merge.Added, rows.Count, product, bucket);
        }
        if (merge.Conflicts.Count == 0)
        {
            // a 90-day partition holds whole 30-day buckets, so this version was compared with every legacy row of the bucket
            await redis.GetDatabase().HashSetAsync(BlobsKey, $"{product}:{bucket}", merge.ETag).ConfigureAwait(false);
            blobs.Add($"{product}:{bucket}");
            return;
        }
        CountUnresolved(state, merge.Conflicts.Count);
        logger.LogWarning("Legacy audit: {Product} bucket {Bucket} has {Conflicts} rows whose archived row of the same time has other values; nothing was overwritten. First at {First:O}", product, bucket, merge.Conflicts.Count, merge.Conflicts[0].TimeStamp);
    }

    private static void CountUnresolved(LegacyAuditState state, int rows)
    {
        state.Unresolved += rows;
        auditedRows.WithLabels("unresolved").Inc(rows);
    }

    /// <summary>Partition keys of one token range (seam for tests).</summary>
    protected virtual Task<List<(string ProductId, short QuarterId)>> ListPartitionsAsync(LegacyTokenRange range, ConsistencyLevel level, CancellationToken ct)
        => bazaar.ListLegacyPartitionsAsync(range, level, ct);

    /// <summary>All rows of one legacy partition in time order (seam for tests).</summary>
    protected virtual IAsyncEnumerable<AggregatedQuickStatus> StreamPartitionAsync(string product, short quarter, ConsistencyLevel level, CancellationToken ct)
        => bazaar.StreamLegacyPartitionAsync(product, quarter, level, ct);
}
