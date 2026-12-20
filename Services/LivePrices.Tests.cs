using System;
using System.Collections.Generic;
using System.Reflection;
using System.Text.Json;
using Coflnet.Sky.SkyAuctionTracker.Controllers;
using Coflnet.Sky.SkyAuctionTracker.Services;
using Coflnet.Sky.SkyBazaar.Models;
using MessagePack;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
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

    [Test]
    public void LivePricesResponseIncludesZeroPricesInJson()
    {
        var service = new BazaarService(new ConfigurationBuilder().Build(), NullLogger<BazaarService>.Instance, null);
        typeof(BazaarService).GetField("currentState", BindingFlags.Instance | BindingFlags.NonPublic)
            .SetValue(service, new List<StorageQuickStatus> { new() { ProductId = "DIAMOND", TimeStamp = DateTime.UtcNow } });
        var controller = new BazaarController(service, null, null);

        var result = (JsonResult)controller.GetLivePrices().Result;
        using var json = JsonDocument.Parse(JsonSerializer.Serialize(result.Value, (JsonSerializerOptions)result.SerializerSettings));
        var quote = json.RootElement[0];

        Assert.That(quote.GetProperty("productId").GetString(), Is.EqualTo("DIAMOND"));
        Assert.That(quote.GetProperty("buyPrice").GetDouble(), Is.Zero);
        Assert.That(quote.GetProperty("sellPrice").GetDouble(), Is.Zero);
    }

    [Test]
    public void LivePricesResponseDisablesCaching()
    {
        var cache = typeof(BazaarController).GetMethod(nameof(BazaarController.GetLivePrices))
            .GetCustomAttribute<ResponseCacheAttribute>();

        Assert.That(cache.NoStore, Is.True);
        Assert.That(cache.Location, Is.EqualTo(ResponseCacheLocation.None));
    }
}
