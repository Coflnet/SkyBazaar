using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Cassandra;
using Coflnet.Sky.SkyBazaar.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;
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

/// <summary>Progress of the audit; the same document with <see cref="Completed"/> set is the marker the drop gate requires.</summary>
internal sealed class LegacyAuditState
{
    public DateTime Started { get; set; }
    public DateTime? Completed { get; set; }
    [JsonConverter(typeof(StringEnumConverter))]
    public ConsistencyLevel Consistency { get; set; }
    public int Pass { get; set; } = 1;
    /// <summary>Token ranges still to scan in this pass.</summary>
    public List<int> Remaining { get; set; } = new();
    /// <summary>Token ranges with an error or an unresolved difference; scanned again in the next pass.</summary>
    public List<int> Failed { get; set; } = new();

    /// <summary>Partitions, rows and superseded rows of the ranges that were clean.</summary>
    public long Partitions { get; set; }
    public long Rows { get; set; }
    public long Superseded { get; set; }
    /// <summary>Differences found and resolved.</summary>
    public long Missing { get; set; }
    public long Mismatched { get; set; }
    public long RepairedBuckets { get; set; }
    /// <summary>Rows without resolution and failed reads or writes of the current pass.</summary>
    public long Unresolved { get; set; }
    public long Errors { get; set; }

    /// <summary>True if this document proves that every row any replica has is archived.</summary>
    [JsonIgnore]
    public bool IsProof => Completed != null && Consistency == ConsistencyLevel.All && Partitions > 0
        && Remaining.Count == 0 && Failed.Count == 0 && Unresolved == 0 && Errors == 0;

    /// <summary>Parses a stored document; null if there is none or it is unreadable.</summary>
    public static LegacyAuditState Parse(string json)
    {
        try
        {
            return string.IsNullOrEmpty(json) ? null : JsonConvert.DeserializeObject<LegacyAuditState>(json);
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
/// partitions that really exist (token-range scan, so delisted products and data behind long gaps are included), compares each
/// row with the blob of its 30-day bucket and merges missing or incomplete rows into the blob. It never writes to Scylla.
/// Runs in the idle time between archive sweeps, so the two never rewrite a blob at the same time. After every token range the
/// progress is saved in Redis (<see cref="StateKey"/>); <see cref="CompleteKey"/> is only written when all ranges were clean.
/// Off by default (<c>HISTORY_ARCHIVE:LEGACY_AUDIT_ENABLED</c>).
/// </summary>
internal class LegacyTableAudit
{
    internal const string StateKey = "bazaar_archive:legacy_audit:v1:state";
    internal const string CompleteKey = "bazaar_archive:legacy_audit:v1:complete";
    internal const int RangeCount = 1024;
    private const int MaxErrorRangesInARow = 3;

    private readonly BazaarService bazaar;
    private readonly IBlobHistoryStore blobStore;
    private readonly IConnectionMultiplexer redis;
    private readonly ILogger logger;
    private readonly bool enabled;
    private readonly ConsistencyLevel consistency;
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
        consistency = ParseConsistency(config["HISTORY_ARCHIVE:LEGACY_AUDIT_CONSISTENCY"]);
        partitionPauseMs = int.TryParse(config["HISTORY_ARCHIVE:LEGACY_AUDIT_PARTITION_PAUSE_MS"], out var pause) ? Math.Max(0, pause) : 500;
    }

    /// <summary>Accepts <c>LOCAL_QUORUM</c> and <c>LocalQuorum</c>; anything unknown means ALL, the only level that counts as proof.</summary>
    internal static ConsistencyLevel ParseConsistency(string value)
        => Enum.TryParse<ConsistencyLevel>(value?.Replace("_", ""), true, out var parsed) && Enum.IsDefined(parsed) ? parsed : ConsistencyLevel.All;

    /// <summary>The stored completion marker if it proves the archive complete, otherwise null.</summary>
    internal static async Task<LegacyAuditState> ReadProofAsync(IDatabase db)
    {
        var marker = LegacyAuditState.Parse(await db.StringGetAsync(CompleteKey).ConfigureAwait(false));
        return marker?.IsProof == true ? marker : null;
    }

    /// <summary>Audits token ranges until <paramref name="until"/>, continuing where the last call or process stopped.</summary>
    internal async Task RunAsync(DateTime until, CancellationToken ct)
    {
        if (!enabled)
            return;
        var db = redis.GetDatabase();
        var done = LegacyAuditState.Parse(await db.StringGetAsync(CompleteKey).ConfigureAwait(false));
        if (done != null)
        {
            ReportCompletion(done);
            return;
        }
        if (!await bazaar.HasLegacyMinuteTableAsync().ConfigureAwait(false))
            return;

        var state = await LoadStateAsync(db).ConfigureAwait(false);
        var errorRangesInARow = 0;
        while (state.Remaining.Count > 0 && errorRangesInARow < MaxErrorRangesInARow && DateTime.UtcNow < until)
        {
            var errorsBefore = state.Errors;
            await AuditNextRangeAsync(state, ct).ConfigureAwait(false);
            errorRangesInARow = state.Errors > errorsBefore ? errorRangesInARow + 1 : 0;
            rangesOpen.Set(state.Remaining.Count + state.Failed.Count);
            if (state.Remaining.Count > 0)
                await SaveStateAsync(db, state).ConfigureAwait(false);
        }
        if (state.Remaining.Count == 0)
            await FinishPassAsync(db, state).ConfigureAwait(false);
        else
            LogSummary("paused", state);
    }

    private async Task<LegacyAuditState> LoadStateAsync(IDatabase db)
    {
        var state = LegacyAuditState.Parse(await db.StringGetAsync(StateKey).ConfigureAwait(false));
        // ranges read at another consistency level prove something else
        if (state != null && state.Remaining.Count > 0 && state.Consistency == consistency)
            return state;
        return new LegacyAuditState { Started = DateTime.UtcNow, Consistency = consistency, Remaining = Enumerable.Range(0, RangeCount).ToList() };
    }

    private static Task SaveStateAsync(IDatabase db, LegacyAuditState state) => db.StringSetAsync(StateKey, state.Serialise());

    /// <summary>Marks the audit complete, or queues the failed ranges for the next pass (which starts after the next sweep).</summary>
    private async Task FinishPassAsync(IDatabase db, LegacyAuditState state)
    {
        if (state.Failed.Count == 0)
        {
            state.Completed = DateTime.UtcNow;
            await db.StringSetAsync(CompleteKey, state.Serialise()).ConfigureAwait(false);
            await db.KeyDeleteAsync(StateKey).ConfigureAwait(false);
            LogSummary("complete", state);
            ReportCompletion(state);
            return;
        }
        LogSummary("pass finished with open ranges, marker withheld", state);
        state.Remaining = state.Failed;
        state.Failed = new List<int>();
        state.Unresolved = 0;
        state.Errors = 0;
        state.Pass++;
        await SaveStateAsync(db, state).ConfigureAwait(false);
    }

    private void ReportCompletion(LegacyAuditState state)
    {
        rangesOpen.Set(0);
        if (state.IsProof)
            completeTimestamp.Set(new DateTimeOffset(state.Completed.Value).ToUnixTimeSeconds());
        else
            logger.LogWarning("Legacy audit: the marker {Key} is no proof (consistency {Consistency}, {Partitions} partitions); delete it to audit again.", CompleteKey, state.Consistency, state.Partitions);
    }

    private void LogSummary(string status, LegacyAuditState s)
        => logger.LogInformation("Legacy audit {Status}: pass={Pass} consistency={Consistency} rangesRemaining={Remaining} rangesFailed={Failed} partitions={Partitions} rows={Rows} superseded={Superseded} missing={Missing} mismatched={Mismatched} repairedBuckets={Repaired} unresolved={Unresolved} errors={Errors}",
            status, s.Pass, s.Consistency, s.Remaining.Count, s.Failed.Count, s.Partitions, s.Rows, s.Superseded, s.Missing, s.Mismatched, s.RepairedBuckets, s.Unresolved, s.Errors);

    private async Task AuditNextRangeAsync(LegacyAuditState state, CancellationToken ct)
    {
        var index = state.Remaining[0];
        var openBefore = state.Unresolved + state.Errors;
        var clean = new CleanCounts();
        try
        {
            var partitions = await ListPartitionsAsync(new LegacyTokenRange(index, RangeCount), consistency, ct).ConfigureAwait(false);
            foreach (var (product, quarter) in partitions)
                await AuditPartitionAsync(product, quarter, state, clean, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            CountError(state);
            logger.LogWarning(ex, "Legacy audit: listing token range {Range} failed; retrying in the next pass", index);
        }

        state.Remaining.RemoveAt(0);
        if (state.Unresolved + state.Errors > openBefore)
        {
            state.Failed.Add(index);
            return;
        }
        state.Partitions += clean.Partitions;
        state.Rows += clean.Rows;
        state.Superseded += clean.Superseded;
    }

    private sealed class CleanCounts
    {
        public int Partitions;
        public long Rows;
        public long Superseded;
    }

    private static void CountError(LegacyAuditState state)
    {
        state.Errors++;
        auditErrors.Inc();
    }

    /// <summary>Compares one partition; an error is counted and does not keep the rest of the range from being checked.</summary>
    private async Task AuditPartitionAsync(string product, short quarter, LegacyAuditState state, CleanCounts clean, CancellationToken ct)
    {
        try
        {
            var rows = await LoadPartitionAsync(product, quarter, consistency, ct).ConfigureAwait(false);
            if (rows.Count == 0)
                throw new InvalidOperationException("The partition was listed but returned no rows");
            foreach (var bucket in rows.GroupBy(r => ArchivedMinuteBlock.GetBucketId(r.TimeStamp)))
                clean.Superseded += await AuditBucketAsync(product, bucket.Key, bucket.ToList(), state, ct).ConfigureAwait(false);
            clean.Partitions++;
            clean.Rows += rows.Count;
            auditedPartitions.Inc();
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            CountError(state);
            logger.LogWarning(ex, "Legacy audit: {Product} quarter {Quarter} failed; retrying in the next pass", product, quarter);
        }
        if (partitionPauseMs > 0)
            await Task.Delay(partitionPauseMs, ct).ConfigureAwait(false);
    }

    /// <summary>Compares, repairs and re-verifies one 30-day bucket. Returns the number of superseded rows.</summary>
    private async Task<int> AuditBucketAsync(string product, int bucket, List<AggregatedQuickStatus> rows, LegacyAuditState state, CancellationToken ct)
    {
        if (ArchivedMinuteBlock.BucketEnd(bucket) > DateTime.UtcNow)
        {
            CountUnresolved(state, rows.Count);
            logger.LogWarning("Legacy audit: {Product} has {Rows} rows in bucket {Bucket}, which is still open and can not be archived yet", product, rows.Count, bucket);
            return 0;
        }
        var stored = await blobStore.ReadBlobUncachedAsync(product, bucket, ct).ConfigureAwait(false);
        var found = LegacyRowComparison.Compare(stored, rows);
        auditedRows.WithLabels("missing").Inc(found.Missing);
        auditedRows.WithLabels("mismatched").Inc(found.Mismatched);
        var final = found.Repairable.Count == 0 ? found : await RepairAsync(product, bucket, stored, found, rows, ct).ConfigureAwait(false);
        auditedRows.WithLabels("superseded").Inc(final.Superseded);

        if (found.Repairable.Count > 0 && final.Repairable.Count == 0)
        {
            state.Missing += found.Missing;
            state.Mismatched += found.Mismatched;
            state.RepairedBuckets++;
            repairedBuckets.Inc();
            logger.LogInformation("Legacy audit: completed {Product} bucket {Bucket} ({Missing} rows were missing, {Mismatched} incomplete)", product, bucket, found.Missing, found.Mismatched);
        }
        if (!final.IsComplete)
        {
            var open = final.Conflicts.Concat(final.Repairable).ToList();
            CountUnresolved(state, open.Count);
            logger.LogWarning("Legacy audit: {Product} bucket {Bucket} has {Open} rows that differ from the archive and were not overwritten, first at {First:O}", product, bucket, open.Count, open[0].TimeStamp);
        }
        auditedRows.WithLabels("ok").Inc(rows.Count - final.Superseded - final.Conflicts.Count - final.Repairable.Count);
        return final.Superseded;
    }

    private static void CountUnresolved(LegacyAuditState state, int rows)
    {
        state.Unresolved += rows;
        auditedRows.WithLabels("unresolved").Inc(rows);
    }

    /// <summary>Merges the rows into the blob through the verified write path of the sweep and compares what was read back.</summary>
    private async Task<LegacyRowComparison> RepairAsync(string product, int bucket, ArchivedMinuteBlock stored, LegacyRowComparison found, List<AggregatedQuickStatus> rows, CancellationToken ct)
    {
        var kept = stored?.ToRows() ?? Enumerable.Empty<AggregatedQuickStatus>();
        // the first argument wins between equally good rows: the stored row, unless it comes from the lossy v1 format
        var merged = stored?.FormatVersion < 2
            ? HistoryArchiveService.MergeForArchive(found.Repairable, kept)
            : HistoryArchiveService.MergeForArchive(kept, found.Repairable);
        var readBack = await HistoryArchiveService.WriteVerifiedAsync(blobStore, product, bucket, merged, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Read-back verification of bucket {bucket} failed");
        return LegacyRowComparison.Compare(readBack, rows);
    }

    /// <summary>Partition keys of one token range (seam for tests).</summary>
    protected virtual Task<List<(string ProductId, short QuarterId)>> ListPartitionsAsync(LegacyTokenRange range, ConsistencyLevel level, CancellationToken ct)
        => bazaar.ListLegacyPartitionsAsync(range, level, ct);

    /// <summary>All rows of one legacy partition (seam for tests).</summary>
    protected virtual Task<List<AggregatedQuickStatus>> LoadPartitionAsync(string product, short quarter, ConsistencyLevel level, CancellationToken ct)
        => bazaar.LoadLegacyPartitionAsync(product, quarter, level, ct);
}
