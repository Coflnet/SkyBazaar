using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.SkyBazaar.Models;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

/// <summary>
/// Outcome of merging rows into a blob. <paramref name="Conflicts"/> are rows whose timestamp the blob holds with other values;
/// they are not archived and must not be deleted from their source. <paramref name="ETag"/> is the blob version that was verified.
/// </summary>
internal sealed record ArchiveMergeResult(int Added, IReadOnlyList<AggregatedQuickStatus> Conflicts, string ETag);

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
            if (union.Added == 0)
                return new(0, union.Conflicts, stored?.ETag);
            var block = ArchivedMinuteBlock.FromRows(productId, bucketId, union.Rows());
            if (!await store.TryWriteBlobAsync(block, stored?.ETag, ct).ConfigureAwait(false))
            {
                writeConflicts.Inc();
                continue;
            }
            blocksRewritten.Inc();
            var readBack = await store.ReadBlobUncachedAsync(productId, bucketId, ct).ConfigureAwait(false);
            if (ArchiveUnion.HoldsEverything(readBack, stored, rows, union.Conflicts))
                return new(union.Added, union.Conflicts, readBack.ETag);
            verifyFailures.Inc();
            return null;
        }
        throw new InvalidOperationException($"The blob of {productId} bucket {bucketId} was changed by another writer {MaxAttempts} times in a row");
    }
}

/// <summary>Union of a stored blob and further rows, keyed by the exact (millisecond) timestamp.</summary>
internal sealed class ArchiveUnion
{
    private readonly Dictionary<long, AggregatedQuickStatus> byTime;

    /// <summary>Number of rows the stored blob did not hold.</summary>
    public int Added { get; }
    /// <summary>Rows that differ from the stored row of the same time.</summary>
    public List<AggregatedQuickStatus> Conflicts { get; } = new();

    public ArchiveUnion(ArchivedMinuteBlock stored, IEnumerable<AggregatedQuickStatus> rows)
    {
        byTime = RowsOf(stored).ToDictionary(TimeKey);
        foreach (var row in rows)
        {
            if (byTime.TryAdd(TimeKey(row), row))
                Added++;
            else if (!SameValues(byTime[TimeKey(row)], row))
                Conflicts.Add(row);
        }
    }

    /// <summary>All rows, ascending by time.</summary>
    public List<AggregatedQuickStatus> Rows() => byTime.Values.OrderBy(r => r.TimeStamp).ToList();

    /// <summary>True if the block holds every stored and every new row unchanged, apart from the reported conflicts.</summary>
    public static bool HoldsEverything(ArchivedMinuteBlock block, ArchivedMinuteBlock stored, IReadOnlyList<AggregatedQuickStatus> rows, IReadOnlyCollection<AggregatedQuickStatus> conflicts)
    {
        var held = RowsOf(block).ToLookup(TimeKey);
        bool Holds(AggregatedQuickStatus row) => held[TimeKey(row)].Any(r => SameValues(r, row));
        return rows.All(r => Holds(r) || conflicts.Contains(r)) && RowsOf(stored).All(Holds);
    }

    private static List<AggregatedQuickStatus> RowsOf(ArchivedMinuteBlock block) => block?.ToRows().ToList() ?? new();

    private static long TimeKey(AggregatedQuickStatus row) => row.TimeStamp.Ticks / TimeSpan.TicksPerMillisecond;

    private static bool SameValues(AggregatedQuickStatus a, AggregatedQuickStatus b)
        => Numbers(a).Equals(Numbers(b)) && a.ReferenceId == b.ReferenceId
            && SameBytes(a.SerialisedBuyOrders, b.SerialisedBuyOrders)
            && SameBytes(a.SerialisedSellOrders, b.SerialisedSellOrders);

    private static (double, double, long, long, long, long, int, int, float, float, float, float, short) Numbers(AggregatedQuickStatus r)
        => (r.BuyPrice, r.SellPrice, r.BuyVolume, r.SellVolume, r.BuyMovingWeek, r.SellMovingWeek, r.BuyOrdersCount, r.SellOrdersCount,
            r.MaxBuy, r.MaxSell, r.MinBuy, r.MinSell, r.Count);

    private static bool SameBytes(byte[] a, byte[] b) => (a == null) == (b == null) && a.AsSpan().SequenceEqual(b);
}
