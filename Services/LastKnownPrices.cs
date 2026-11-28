using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Coflnet.Sky.SkyBazaar.Models;

namespace Coflnet.Sky.SkyBazaar.Services;

/// <summary>
/// Remembers the last non-zero buy and sell price per product so the current prices endpoint
/// can fall back to them while a product has no orders on that side.
/// </summary>
public class LastKnownPrices
{
    public static readonly TimeSpan DefaultMaxAge = TimeSpan.FromHours(24);

    private readonly ConcurrentDictionary<string, PricePoint> buy = new();
    private readonly ConcurrentDictionary<string, PricePoint> sell = new();
    private readonly TimeSpan maxAge;

    private record PricePoint(double Price, DateTime Timestamp);

    public LastKnownPrices(TimeSpan? maxAge = null)
    {
        this.maxAge = maxAge ?? DefaultMaxAge;
    }

    /// <summary>Records the non-zero prices of the given snapshot.</summary>
    public void Update(IEnumerable<StorageQuickStatus> statuses)
    {
        foreach (var status in statuses)
        {
            if (string.IsNullOrEmpty(status.ProductId))
                continue;
            Remember(buy, status.ProductId, status.BuyPrice, status.TimeStamp);
            Remember(sell, status.ProductId, status.SellPrice, status.TimeStamp);
        }
    }

    /// <summary>Returns the current buy price or, if it is 0, the last known one that is not older than the max age.</summary>
    public double BuyPrice(string productId, double current, DateTime now) => Fill(buy, productId, current, now);

    /// <summary>Returns the current sell price or, if it is 0, the last known one that is not older than the max age.</summary>
    public double SellPrice(string productId, double current, DateTime now) => Fill(sell, productId, current, now);

    private static void Remember(ConcurrentDictionary<string, PricePoint> store, string productId, double price, DateTime timestamp)
    {
        if (price <= 0 || double.IsNaN(price))
            return;
        store.AddOrUpdate(productId, new PricePoint(price, timestamp),
            (_, existing) => timestamp >= existing.Timestamp ? new PricePoint(price, timestamp) : existing);
    }

    private double Fill(ConcurrentDictionary<string, PricePoint> store, string productId, double current, DateTime now)
    {
        if (current > 0)
            return current;
        if (!store.TryGetValue(productId, out var known))
            return current;
        return now - known.Timestamp <= maxAge ? known.Price : current;
    }
}
