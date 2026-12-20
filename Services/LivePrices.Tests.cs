using System;
using Coflnet.Sky.SkyAuctionTracker.Services;
using Coflnet.Sky.SkyBazaar.Models;
using MessagePack;
using NUnit.Framework;

namespace Coflnet.Sky.SkyBazaar.Services;

public class LivePricesTests
{
    private static readonly DateTime Now = new(2026, 12, 20, 12, 0, 0, DateTimeKind.Utc);

    [Test]
    public void LivePricesUseLatestBookAndKeepEmptyAskAtZero()
    {
        var quotes = BazaarService.LivePrices([
            new() { ProductId = "OLD", TimeStamp = Now.AddSeconds(-20), BuyPrice = 77 },
            new() { ProductId = "EMPTY_ASK", TimeStamp = Now, BuyPrice = 10, SellPrice = 2,
                SerialisedSellOrders = MessagePackSerializer.Serialize<dev.SellOrder[]>([new() { Amount = 2, PricePerUnit = 5 }]) },
            new() { ProductId = "DIAMOND", TimeStamp = Now, BuyPrice = 20, SellPrice = 3,
                SerialisedBuyOrders = MessagePackSerializer.Serialize<dev.BuyOrder[]>([
                    new() { Amount = 0, PricePerUnit = 1 }, new() { Amount = 2, PricePerUnit = 10 }, new() { Amount = 5, PricePerUnit = 7 }]),
                SerialisedSellOrders = MessagePackSerializer.Serialize<dev.SellOrder[]>([
                    new() { Amount = 3, PricePerUnit = 4 }, new() { Amount = 5, PricePerUnit = 6 }]) },
        ], Now);

        Assert.That(quotes.ConvertAll(q => (q.ProductId, q.BuyPrice, q.SellPrice)), Is.EqualTo(new[]
        {
            ("EMPTY_ASK", 0d, 5d),
            ("DIAMOND", 7d, 6d),
        }));
    }

    [Test]
    public void LivePricesRejectAnOldSnapshot()
    {
        var quotes = BazaarService.LivePrices([new() { ProductId = "DIAMOND", TimeStamp = Now.AddMinutes(-3) }], Now);

        Assert.That(quotes, Is.Empty);
    }
}
