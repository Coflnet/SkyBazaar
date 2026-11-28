using System;
using Coflnet.Sky.SkyBazaar.Models;
using NUnit.Framework;

namespace Coflnet.Sky.SkyBazaar.Services;

public class LastKnownPricesTests
{
    private static readonly DateTime Start = new(2026, 11, 27, 12, 0, 0, DateTimeKind.Utc);

    private static StorageQuickStatus Status(double buy, double sell, DateTime time)
        => new() { ProductId = "ENCHANTED_COAL", BuyPrice = buy, SellPrice = sell, TimeStamp = time };

    [Test]
    public void ZeroSellPriceServesLastKnown()
    {
        var prices = new LastKnownPrices();
        prices.Update(new[] { Status(10, 8, Start) });
        prices.Update(new[] { Status(10, 0, Start.AddMinutes(1)) });

        Assert.That(prices.SellPrice("ENCHANTED_COAL", 0, Start.AddMinutes(2)), Is.EqualTo(8));
    }

    [Test]
    public void ZeroBuyPriceServesLastKnown()
    {
        var prices = new LastKnownPrices();
        prices.Update(new[] { Status(10, 8, Start) });

        Assert.That(prices.BuyPrice("ENCHANTED_COAL", 0, Start.AddMinutes(2)), Is.EqualTo(10));
    }

    [Test]
    public void OlderThanMaxAgeServesZero()
    {
        var prices = new LastKnownPrices();
        prices.Update(new[] { Status(10, 8, Start) });

        Assert.That(prices.SellPrice("ENCHANTED_COAL", 0, Start.AddHours(25)), Is.EqualTo(0));
    }

    [Test]
    public void NewNonZeroReplacesLastKnown()
    {
        var prices = new LastKnownPrices();
        prices.Update(new[] { Status(10, 8, Start) });
        prices.Update(new[] { Status(10, 9, Start.AddMinutes(5)) });

        Assert.That(prices.SellPrice("ENCHANTED_COAL", 0, Start.AddMinutes(10)), Is.EqualTo(9));
    }

    [Test]
    public void CurrentNonZeroIsNotOverridden()
    {
        var prices = new LastKnownPrices();
        prices.Update(new[] { Status(10, 8, Start) });

        Assert.That(prices.SellPrice("ENCHANTED_COAL", 7, Start.AddMinutes(1)), Is.EqualTo(7));
    }

    [Test]
    public void UnknownProductStaysZero()
    {
        Assert.That(new LastKnownPrices().SellPrice("NOPE", 0, Start), Is.EqualTo(0));
    }
}
