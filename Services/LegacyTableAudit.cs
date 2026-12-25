using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.SkyBazaar.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

/// <summary>
/// Compares every row of the legacy table <c>QuickStatusMin</c> with the archive and adds the missing ones, as proof that the table can
/// be dropped. The table itself is scanned by token range, so products and times the archive sweep never visits are included. The Redis
/// hash <see cref="Key"/> is progress, manifest and proof: <c>target</c> says which table and archive were compared, one field per token
/// range is written once all of its rows are archived, <c>completed</c> is set when no range is left.
/// </summary>
public class LegacyTableAudit
{
    internal const string Key = "bazaar_archive:legacy_audit";
    internal const string TargetField = "target";
    internal const string CompletedField = "completed";
    internal const int RangeCount = 1024;
    private const int MaxErrorsInARow = 3;
    private const string FormatVersion = "1";
    /// <summary>Other processes may serve a cached blob from before the audit for one hour; twice that before the table can go.</summary>
    private static readonly TimeSpan minProofAge = TimeSpan.FromHours(2);

    private static readonly Prometheus.Counter auditedRows = Prometheus.Metrics.CreateCounter("sky_bazaar_legacy_audit_rows",
        "Legacy rows compared with the archive, by result", "result");

    private readonly BazaarService bazaar;
    private readonly IBlobHistoryStore blobStore;
    private readonly IConnectionMultiplexer redis;
    private readonly ILogger logger;
    private readonly bool enabled;
    private readonly int partitionPauseMs;
    private int nextRange;

    /// <summary>
    /// A clean token range: its row count and the version of each blob ("product:bucket") that holds its rows. The target is repeated
    /// because a process with other settings could still write a range after the hash was started anew.
    /// </summary>
    internal sealed record CleanRange(string Target, DateTime Finished, int Rows, Dictionary<string, string> Blobs);

    /// <summary>Created by the archive service, which runs the audit between its sweeps.</summary>
    public LegacyTableAudit(BazaarService bazaar, IBlobHistoryStore blobStore, IConnectionMultiplexer redis, IConfiguration config, ILogger logger)
    {
        this.bazaar = bazaar;
        this.blobStore = blobStore;
        this.redis = redis;
        this.logger = logger;
        enabled = bool.TryParse(config["HISTORY_ARCHIVE:LEGACY_AUDIT_ENABLED"], out var on) && on;
        partitionPauseMs = int.TryParse(config["HISTORY_ARCHIVE:LEGACY_AUDIT_PARTITION_PAUSE_MS"], out var pause) ? pause : 500;
    }

    /// <summary>Audits open token ranges until the given time, at least one. Errors are logged and retried by the next call.</summary>
    internal async Task RunAsync(DateTime until, CancellationToken ct)
    {
        if (!enabled)
            return;
        try
        {
            await AuditOpenRangesAsync(until, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            logger.LogError(ex, "Legacy audit failed; continuing after the next archive sweep");
        }
    }

    private async Task AuditOpenRangesAsync(DateTime until, CancellationToken ct)
    {
        var target = await ReadTargetAsync().ConfigureAwait(false);
        if (target == null)
            return; // the table is already gone
        var db = redis.GetDatabase();
        if (await db.HashGetAsync(Key, TargetField).ConfigureAwait(false) != target)
        {
            await db.KeyDeleteAsync(Key).ConfigureAwait(false);
            await db.HashSetAsync(Key, TargetField, target).ConfigureAwait(false);
        }
        if (await db.HashExistsAsync(Key, CompletedField).ConfigureAwait(false))
            return;

        var clean = CleanRanges(await db.HashGetAllAsync(Key).ConfigureAwait(false), target);
        var errorsInARow = 0;
        for (var i = 0; i < RangeCount && errorsInARow < MaxErrorsInARow; i++)
        {
            // continues where the last call stopped, so ranges that stay unresolved do not keep the others waiting
            var range = nextRange;
            nextRange = (nextRange + 1) % RangeCount;
            if (clean.ContainsKey(range))
                continue;
            try
            {
                var result = await AuditRangeAsync(range, target, ct).ConfigureAwait(false);
                errorsInARow = 0;
                if (result != null)
                {
                    await db.HashSetAsync(Key, range, JsonSerializer.Serialize(result)).ConfigureAwait(false);
                    clean[range] = result;
                }
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                errorsInARow++;
                logger.LogError(ex, "Legacy audit: token range {Range} failed and will be scanned again", range);
            }
            if (DateTime.UtcNow >= until)
                break;
        }

        var rows = clean.Values.Sum(r => (long)r.Rows);
        logger.LogInformation("Legacy audit: {Clean} of {Total} token ranges are clean, {Rows} rows", clean.Count, RangeCount, rows);
        if (clean.Count == RangeCount && rows > 0)
            await db.HashSetAsync(Key, CompletedField, DateTime.UtcNow.ToString("O")).ConfigureAwait(false);
    }

    /// <summary>Archives all rows of one token range; null if some of them are unresolved.</summary>
    private async Task<CleanRange> AuditRangeAsync(int range, string target, CancellationToken ct)
    {
        var (start, end) = TokenRange(range);
        var partitions = await bazaar.ReadLegacyForAuditAsync("DISTINCT ProductId, QuaterId",
            "token(ProductId, QuaterId) >= ? AND token(ProductId, QuaterId) <= ?", ct, start, end).ToListAsync(ct).ConfigureAwait(false);
        var result = new CleanRange(target, DateTime.UtcNow, 0, new());
        var allResolved = true;
        foreach (var partition in partitions)
        {
            var rows = 0;
            await foreach (var bucket in ReadBucketsAsync(partition.ProductId, partition.QuaterId, ct).ConfigureAwait(false))
            {
                rows += bucket.Count;
                allResolved &= await AuditBucketAsync(partition.ProductId, bucket, result.Blobs, ct).ConfigureAwait(false);
            }
            if (rows == 0)
                throw new InvalidOperationException($"{partition.ProductId} quarter {partition.QuaterId} is listed but has no rows");
            result = result with { Rows = result.Rows + rows };
            await Task.Delay(partitionPauseMs, ct).ConfigureAwait(false);
        }
        return allResolved ? result with { Finished = DateTime.UtcNow } : null;
    }

    /// <summary>The rows of a partition arrive in time order; only one 30-day bucket of them is kept in memory.</summary>
    private async IAsyncEnumerable<List<AggregatedQuickStatus>> ReadBucketsAsync(string product, short quarter,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        var bucket = new List<AggregatedQuickStatus>();
        await foreach (var row in bazaar.ReadLegacyForAuditAsync("*", "ProductId = ? AND QuaterId = ?", ct, product, quarter).ConfigureAwait(false))
        {
            if (bucket.Count > 0 && BucketOf(bucket[0]) != BucketOf(row))
            {
                yield return bucket;
                bucket = new();
            }
            bucket.Add(row);
        }
        if (bucket.Count > 0)
            yield return bucket;
    }

    /// <summary>Adds missing rows to the blob and notes its version. False if rows can not be archived yet or are archived with other values.</summary>
    private async Task<bool> AuditBucketAsync(string product, List<AggregatedQuickStatus> rows, Dictionary<string, string> blobs, CancellationToken ct)
    {
        var bucketId = BucketOf(rows[0]);
        var now = DateTime.UtcNow;
        if (ArchivedMinuteBlock.BucketEnd(bucketId) > now || rows.Any(r => r.TimeStamp >= now.AddDays(-bazaar.RetentionHotDays)))
        {
            auditedRows.WithLabels("too_recent").Inc(rows.Count);
            logger.LogWarning("Legacy audit: {Product} bucket {Bucket} is still open or hot, its token range stays open", product, bucketId);
            return false;
        }
        var merge = await HistoryArchiveService.MergeIntoBlobAsync(blobStore, product, bucketId, rows, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Read-back of {product} bucket {bucketId} does not match what was written");
        blobs[product + ":" + bucketId] = merge.ETag;
        auditedRows.WithLabels("compared").Inc(rows.Count);
        auditedRows.WithLabels("added").Inc(merge.Added);
        auditedRows.WithLabels("unresolved").Inc(merge.Conflicts.Count);
        if (merge.Conflicts.Count == 0)
            return true;
        logger.LogError("Legacy audit: {Count} rows of {Product} bucket {Bucket} are archived with other values, first at {Time:O}",
            merge.Conflicts.Count, product, bucketId, merge.Conflicts[0].TimeStamp);
        return false;
    }

    /// <summary>Why the legacy table must not be dropped; null if a finished audit of this table still matches the archive.</summary>
    internal async Task<string> FindDropObstacleAsync(CancellationToken ct)
    {
        var target = await ReadTargetAsync().ConfigureAwait(false);
        var db = redis.GetDatabase();
        var hash = await db.HashGetAllAsync(Key).ConfigureAwait(false);
        var completed = Field(hash, CompletedField);
        if (target == null || Field(hash, TargetField) != target)
            return $"the audit is for '{Field(hash, TargetField)}' instead of '{target}'";
        if (!DateTimeOffset.TryParse(completed, out var completedAt) || DateTimeOffset.UtcNow - completedAt < minProofAge)
            return $"the audit is not completed for {minProofAge.TotalHours} hours (completed: '{completed}')";
        var clean = CleanRanges(hash, target);
        if (clean.Count != RangeCount)
            return $"only {clean.Count} of {RangeCount} token ranges are proven";

        var changed = await FindChangedBlobAsync(clean.Values, ct).ConfigureAwait(false);
        if (changed != null)
            return $"blob {changed} changed since the audit";
        // checking the blobs takes a while, a new audit or a recreated table in the meantime voids the proof
        if (await db.HashGetAsync(Key, TargetField).ConfigureAwait(false) != target
            || await db.HashGetAsync(Key, CompletedField).ConfigureAwait(false) != completed
            || await ReadTargetAsync().ConfigureAwait(false) != target)
            return "the audit or the table changed during the check";
        return null;
    }

    private async Task<string> FindChangedBlobAsync(IEnumerable<CleanRange> ranges, CancellationToken ct)
    {
        // a later range can have added rows to the blob of an earlier one, the last version holds the rows of both
        var versions = new Dictionary<string, string>();
        foreach (var blob in ranges.OrderBy(r => r.Finished).SelectMany(r => r.Blobs))
            versions[blob.Key] = blob.Value;

        var changed = new ConcurrentBag<string>();
        await Parallel.ForEachAsync(versions, new ParallelOptions { MaxDegreeOfParallelism = 16, CancellationToken = ct }, async (blob, token) =>
        {
            var separator = blob.Key.LastIndexOf(':'); // product ids can contain colons
            var stored = await blobStore.ReadETagAsync(blob.Key[..separator], int.Parse(blob.Key[(separator + 1)..]), token).ConfigureAwait(false);
            if (stored == null || stored != blob.Value)
                changed.Add(blob.Key);
        }).ConfigureAwait(false);
        return changed.FirstOrDefault();
    }

    /// <summary>What an audit is valid for; null if the legacy table does not exist.</summary>
    private async Task<string> ReadTargetAsync()
    {
        var tableId = await bazaar.GetLegacyTableIdAsync().ConfigureAwait(false);
        return tableId == null ? null : $"{FormatVersion}|{tableId}|{blobStore.Location}|{bazaar.RetentionHotDays}";
    }

    private static Dictionary<int, CleanRange> CleanRanges(HashEntry[] hash, string target)
    {
        return hash.Where(e => e.Name.TryParse(out int range) && range is >= 0 and < RangeCount)
            .Select(e => (Range: (int)e.Name, Result: JsonSerializer.Deserialize<CleanRange>((string)e.Value)))
            .Where(r => r.Result.Target == target)
            .ToDictionary(r => r.Range, r => r.Result);
    }

    private static string Field(HashEntry[] hash, string name) => hash.FirstOrDefault(e => e.Name == name).Value;

    private static int BucketOf(AggregatedQuickStatus row) => ArchivedMinuteBlock.GetBucketId(row.TimeStamp);

    /// <summary>First and last token of one of the equal slices of the Murmur3 ring.</summary>
    internal static (long Start, long End) TokenRange(int range)
    {
        const long size = 1L << 54; // 2^64 tokens / 1024 ranges
        var start = long.MinValue + range * size;
        return (start, start + size - 1);
    }
}
