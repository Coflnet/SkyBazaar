using System;
using System.Collections.Generic;
using System.Linq;
using Coflnet.Sky.SkyBazaar.Models;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

/// <summary>
/// Checks that an archive blob holds the legacy rows of its bucket, timestamps and all values. The archive keeps one row per
/// 5-minute window (<see cref="HistoryArchiveService.MergeForArchive"/>), so a legacy row that lost against an at least equally
/// good row of its window is not a difference: it is only counted as superseded.
/// </summary>
internal sealed class LegacyRowComparison
{
    /// <summary>Rows without any archived row in their 5-minute window.</summary>
    public int Missing { get; private set; }
    /// <summary>Rows that are better than (or lost detail in) what the archive has.</summary>
    public int Mismatched { get; private set; }
    /// <summary>Rows the archive replaced by an at least equally good row of the same window.</summary>
    public int Superseded { get; private set; }
    /// <summary>Missing and mismatched rows; merging them into the blob resolves the difference.</summary>
    public List<AggregatedQuickStatus> Repairable { get; } = new();
    /// <summary>Rows that differ although neither side is better; nothing is overwritten for them.</summary>
    public List<AggregatedQuickStatus> Conflicts { get; } = new();

    /// <summary>True if the blob holds everything.</summary>
    public bool IsComplete => Repairable.Count == 0 && Conflicts.Count == 0;

    private enum Verdict { Same, Superseded, Missing, Mismatched, Conflict }

    /// <summary>Compares <paramref name="legacy"/> rows of one bucket with its blob (null = no blob).</summary>
    public static LegacyRowComparison Compare(ArchivedMinuteBlock block, IEnumerable<AggregatedQuickStatus> legacy)
    {
        var archived = (block?.ToRows() ?? Enumerable.Empty<AggregatedQuickStatus>()).ToLookup(r => HistoryArchiveService.WindowKey(r.TimeStamp));
        // v1 blobs have no order books, reference ids or milliseconds, they can not stand in for a row they do not equal
        var lossyFormat = block?.FormatVersion < 2;
        var result = new LegacyRowComparison();
        foreach (var row in legacy)
            result.Add(row, Judge(row, archived[HistoryArchiveService.WindowKey(row.TimeStamp)].ToList(), lossyFormat));
        return result;
    }

    private void Add(AggregatedQuickStatus row, Verdict verdict)
    {
        switch (verdict)
        {
            case Verdict.Superseded:
                Superseded++;
                break;
            case Verdict.Missing:
                Missing++;
                Repairable.Add(row);
                break;
            case Verdict.Mismatched:
                Mismatched++;
                Repairable.Add(row);
                break;
            case Verdict.Conflict:
                Conflicts.Add(row);
                break;
        }
    }

    private static Verdict Judge(AggregatedQuickStatus legacy, List<AggregatedQuickStatus> window, bool lossyFormat)
    {
        if (window.Count == 0)
            return Verdict.Missing;
        var sameTime = window.Find(r => r.TimeStamp.Ticks == legacy.TimeStamp.Ticks);
        if (sameTime != null && SameValues(sameTime, legacy))
            return Verdict.Same;
        if (lossyFormat)
            return Verdict.Mismatched;

        var archived = sameTime ?? window.Aggregate((best, r) => HistoryArchiveService.IsBetter(r, best) ? r : best);
        var legacyIsBetter = HistoryArchiveService.IsBetter(legacy, archived);
        // one side covers more samples, the other one has the order books: either choice loses something
        var legacyHasBooks = HistoryArchiveService.HasBooks(legacy);
        if (legacyHasBooks != HistoryArchiveService.HasBooks(archived) && legacyIsBetter != legacyHasBooks)
            return Verdict.Conflict;
        if (legacyIsBetter)
            return Verdict.Mismatched;
        var equallyGood = !HistoryArchiveService.IsBetter(archived, legacy);
        return sameTime != null && equallyGood ? Verdict.Conflict : Verdict.Superseded;
    }

    private static bool SameValues(AggregatedQuickStatus a, AggregatedQuickStatus b)
        => Numbers(a).Equals(Numbers(b))
            && SameBytes(a.SerialisedBuyOrders, b.SerialisedBuyOrders)
            && SameBytes(a.SerialisedSellOrders, b.SerialisedSellOrders);

    private static (double, double, long, long, long, long, int, int, float, float, float, float, short, long) Numbers(AggregatedQuickStatus r)
        => (r.BuyPrice, r.SellPrice, r.BuyVolume, r.SellVolume, r.BuyMovingWeek, r.SellMovingWeek, r.BuyOrdersCount, r.SellOrdersCount,
            r.MaxBuy, r.MaxSell, r.MinBuy, r.MinSell, r.Count, r.ReferenceId);

    private static bool SameBytes(byte[] a, byte[] b)
        => a.AsSpan().SequenceEqual(b);
}
