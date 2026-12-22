using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.SkyBazaar.Models;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

/// <summary>
/// Outcome of merging rows into a blob. <paramref name="Conflicts"/> are rows whose timestamp the blob holds with other values;
/// they are not archived and must not be deleted from their source.
/// </summary>
internal sealed record ArchiveMergeResult(int Added, IReadOnlyList<AggregatedQuickStatus> Conflicts);

/// <summary>
/// The only way rows get into a blob: the union of the stored and the given rows by exact timestamp. Stored rows are never removed
/// or changed, so whatever was archived once survives every later sweep, audit or concurrent writer. The write is conditional on the
/// version that was read; if another writer was faster everything is read and merged again.
/// </summary>
internal static class ArchiveBlobMerger
{
    private const int MaxAttempts = 5;

    private static readonly Prometheus.Counter blocksRewritten = Prometheus.Metrics.CreateCounter("sky_bazaar_archive_blocks_rewritten", "Blobs written because the stored blob was missing or did not hold the rows");
    private static readonly Prometheus.Counter verifyFailures = Prometheus.Metrics.CreateCounter("sky_bazaar_archive_verify_failures", "Blob read-back verifications that failed");
    private static readonly Prometheus.Counter writeConflicts = Prometheus.Metrics.CreateCounter("sky_bazaar_archive_write_conflicts", "Blob writes refused because another writer changed the blob in between");

    /// <summary>Merges the rows and verifies the result by an uncached read-back. Null if the read-back does not hold everything.</summary>
    public static async Task<ArchiveMergeResult> MergeAsync(IBlobHistoryStore store, string productId, int bucketId, IReadOnlyList<AggregatedQuickStatus> rows, CancellationToken ct)
    {
        for (var attempt = 0; attempt < MaxAttempts; attempt++)
        {
            var stored = await store.ReadBlobUncachedAsync(productId, bucketId, ct).ConfigureAwait(false);
            var union = new ArchiveUnion(stored, rows);
            var result = new ArchiveMergeResult(union.Added, union.Conflicts);
            if (union.Added == 0)
                return result;
            var block = ArchivedMinuteBlock.FromRows(productId, bucketId, union.Rows());
            if (!await store.TryWriteBlobAsync(block, stored?.ETag, ct).ConfigureAwait(false))
            {
                writeConflicts.Inc();
                continue;
            }
            blocksRewritten.Inc();
            var readBack = await store.ReadBlobUncachedAsync(productId, bucketId, ct).ConfigureAwait(false);
            if (ArchiveUnion.HoldsEverything(readBack, stored, rows, union.Conflicts))
                return result;
            verifyFailures.Inc();
            return null;
        }
        throw new InvalidOperationException($"The blob of {productId} bucket {bucketId} was changed by another writer {MaxAttempts} times in a row");
    }
}

/// <summary>Union of a stored blob and further rows, keyed by the exact (millisecond) timestamp.</summary>
internal sealed class ArchiveUnion
{
    private readonly Dictionary<long, List<AggregatedQuickStatus>> byTime;
    /// <summary>Stored rows of a v1 blob, which had no order books or reference ids and only whole seconds after its first row.</summary>
    private readonly HashSet<AggregatedQuickStatus> lossy = new();
    private readonly DateTime firstStored;

    /// <summary>Number of rows the stored blob did not hold.</summary>
    public int Added { get; }
    /// <summary>Rows that differ from the stored row of the same time.</summary>
    public List<AggregatedQuickStatus> Conflicts { get; } = new();

    public ArchiveUnion(ArchivedMinuteBlock stored, IEnumerable<AggregatedQuickStatus> rows)
    {
        var existing = RowsOf(stored);
        byTime = existing.GroupBy(TimeKey).ToDictionary(g => g.Key, g => g.ToList());
        if (IsLossy(stored))
        {
            lossy.UnionWith(existing);
            firstStored = new DateTime(stored.FirstTimestampTicks, DateTimeKind.Utc);
        }
        foreach (var row in rows)
            if (TryAdd(row))
                Added++;
    }

    /// <summary>All rows, ascending by time.</summary>
    public List<AggregatedQuickStatus> Rows() => byTime.Values.SelectMany(r => r).OrderBy(r => r.TimeStamp).ToList();

    private bool TryAdd(AggregatedQuickStatus row)
    {
        var sameTime = byTime.GetValueOrDefault(TimeKey(row));
        if (sameTime?.Exists(r => SameValues(r, row)) == true)
            return false;
        RemoveLossyCopies(row);
        if (sameTime?.Count > 0)
        {
            Conflicts.Add(row);
            return false;
        }
        byTime[TimeKey(row)] = new() { row };
        return true;
    }

    private void RemoveLossyCopies(AggregatedQuickStatus row)
    {
        if (lossy.Count == 0)
            return;
        var v1Time = firstStored.AddSeconds((row.TimeStamp.Ticks - firstStored.Ticks) / TimeSpan.TicksPerSecond);
        if (byTime.TryGetValue(TimeKey(v1Time), out var candidates))
            candidates.RemoveAll(r => lossy.Contains(r) && IsLossyCopy(r, row));
    }

    /// <summary>True if the block holds every stored and every new row unchanged, apart from the reported conflicts.</summary>
    public static bool HoldsEverything(ArchivedMinuteBlock block, ArchivedMinuteBlock stored, IReadOnlyList<AggregatedQuickStatus> rows, IReadOnlyCollection<AggregatedQuickStatus> conflicts)
    {
        var held = RowsOf(block).ToLookup(TimeKey);
        bool Holds(AggregatedQuickStatus row) => held[TimeKey(row)].Any(r => SameValues(r, row));
        var wasLossy = IsLossy(stored);
        return rows.All(r => Holds(r) || conflicts.Contains(r))
            && RowsOf(stored).All(r => Holds(r) || wasLossy && rows.Any(n => IsLossyCopy(r, n)));
    }

    private static List<AggregatedQuickStatus> RowsOf(ArchivedMinuteBlock block) => block?.ToRows().ToList() ?? new();

    private static bool IsLossy(ArchivedMinuteBlock block) => block?.FormatVersion < 2;

    private static long TimeKey(AggregatedQuickStatus row) => TimeKey(row.TimeStamp);
    private static long TimeKey(DateTime time) => time.Ticks / TimeSpan.TicksPerMillisecond;

    /// <summary>True if a row of a v1 blob is what v1 kept of <paramref name="full"/>: less than a second earlier, same numbers, nothing else stored.</summary>
    private static bool IsLossyCopy(AggregatedQuickStatus v1, AggregatedQuickStatus full)
        => (full.TimeStamp.Ticks - v1.TimeStamp.Ticks) is >= 0 and < TimeSpan.TicksPerSecond && Numbers(v1).Equals(Numbers(full))
            && v1.ReferenceId == 0 && v1.SerialisedBuyOrders == null && v1.SerialisedSellOrders == null;

    private static bool SameValues(AggregatedQuickStatus a, AggregatedQuickStatus b)
        => Numbers(a).Equals(Numbers(b)) && a.ReferenceId == b.ReferenceId
            && SameBytes(a.SerialisedBuyOrders, b.SerialisedBuyOrders)
            && SameBytes(a.SerialisedSellOrders, b.SerialisedSellOrders);

    private static (double, double, long, long, long, long, int, int, float, float, float, float, short) Numbers(AggregatedQuickStatus r)
        => (r.BuyPrice, r.SellPrice, r.BuyVolume, r.SellVolume, r.BuyMovingWeek, r.SellMovingWeek, r.BuyOrdersCount, r.SellOrdersCount,
            r.MaxBuy, r.MaxSell, r.MinBuy, r.MinSell, r.Count);

    private static bool SameBytes(byte[] a, byte[] b) => (a == null) == (b == null) && a.AsSpan().SequenceEqual(b);
}
