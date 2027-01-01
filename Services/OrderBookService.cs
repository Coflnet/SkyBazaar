using System;
using System.Diagnostics;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Threading;
using Cassandra;
using Cassandra.Data.Linq;
using Cassandra.Mapping;
using Coflnet.Sky.Core;
using Coflnet.Sky.EventBroker.Client.Api;
using Coflnet.Sky.Items.Client.Api;
using Coflnet.Sky.SkyBazaar.Models;
using dev;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using StackExchange.Redis;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

public class OrderBookService
{
    private const int OrderBookLoadPageSize = 4096;
    private static readonly TimeSpan ClosedRetention = TimeSpan.FromDays(7);
    private static readonly ParallelOptions LedgerConcurrency = new() { MaxDegreeOfParallelism = 8 };
    private readonly IMessageApi messageApi;
    private IItemsApi itemsApi;
    private Table<OrderEntry> orderBookTable;
    private ISessionContainer sessionContainer;
    private ILogger<OrderBookService> logger;
    private ConcurrentDictionary<string, OrderBook> cache = new ConcurrentDictionary<string, OrderBook>();
    private ConcurrentDictionary<string, DateTime> lastKafkaUpdateTime = new ConcurrentDictionary<string, DateTime>();
    private HashSet<string> lastBazaarItems = new();
    private readonly ConcurrentDictionary<string, SemaphoreSlim> itemLocks = new();
    // Both indexes reference the same entries. Membership changes hold the item's lock.
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, OrderEntry>> ordersByItem = new();
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, OrderEntry>> ordersByUser = new();
    private readonly ConcurrentDictionary<string, DateTime> marketFillTimes = new();
    private readonly BazaarOrderPublisher publisher;
    private volatile bool ordersLoaded;
    private readonly TaskCompletionSource active = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal Task Active => active.Task;
    internal DateTime RestoredAt { get; private set; }
    public virtual bool IsReady => ordersLoaded;
    private readonly ConcurrentDictionary<(string Item, string User, DateTime Time), byte> removedDuringLoad = new();
    private readonly ConcurrentDictionary<string, SemaphoreSlim> playerLocks = new();
    private readonly ConcurrentDictionary<string, DateTime> playerObservationTimes = new();
    private static DateTime DatabaseTime(DateTime time) =>
        new(time.ToUniversalTime().Ticks / TimeSpan.TicksPerMillisecond * TimeSpan.TicksPerMillisecond, DateTimeKind.Utc);
    private static IEnumerable<OrderEntry> IndexedOrders(ConcurrentDictionary<string, ConcurrentDictionary<string, OrderEntry>> index, string key) =>
        index.TryGetValue(key, out var orders) ? orders.Select(pair => pair.Value) : Enumerable.Empty<OrderEntry>();

    private IEnumerable<OrderEntry> AllUserOrders => ordersByItem.SelectMany(item => item.Value.Select(pair => pair.Value));

    private void IndexOrder(OrderEntry order)
    {
        var id = OrderId(order);
        ordersByItem.GetOrAdd(order.ItemId, _ => new())[id] = order;
        ordersByUser.GetOrAdd(order.UserId, _ => new())[id] = order;
    }

    internal List<OrderEntry> GetUserOrders(string userId) => IndexedOrders(ordersByUser, userId)
        .Where(o => !o.ClosedAt.HasValue).Select(o => o.Copy()).ToList();

    internal List<OrderEntry> GetSnapshotOrders(string userId) => IndexedOrders(ordersByUser, userId)
        .Where(o => !o.ClosedAt.HasValue || o.ClosedAt > DateTime.UtcNow - ClosedRetention).Select(o => o.Copy()).ToList();

    internal Task<string> GetSnapshot(string userId) =>
        publisher.Publish(userId, null, false, () => GetSnapshotOrders(userId), notify: false);

    internal static string OrderId(OrderEntry o) => OrderId(o.UserId, o.ItemId, o.Timestamp, o.IsSell);

    private static string OrderId(string userId, string itemId, DateTime timestamp, bool isSell) =>
        $"{userId}:{itemId}:{timestamp.Ticks}:{isSell}";

    protected virtual Task PublishOrders(OrderEntry changed, bool created = false) =>
        publisher.Publish(changed.UserId, changed.PlayerName, created,
            () => GetSnapshotOrders(changed.UserId));

    public OrderBookService(ISessionContainer service, IMessageApi messageApi, IItemsApi itemsApi, ILogger<OrderBookService> logger, BazaarOrderPublisher publisher)
    {
        sessionContainer = service;
        this.messageApi = messageApi;
        this.itemsApi = itemsApi;
        this.logger = logger;
        this.publisher = publisher;
    }

    internal async Task<OrderBook> GetOrderBook(string itemTag)
    {
        var gate = itemLocks.GetOrAdd(itemTag, _ => new(1));
        await gate.WaitAsync();
        try
        {
            var book = cache.GetValueOrDefault(itemTag, new());
            return new OrderBook { Buy = book.Buy.Select(o => o.Copy()).ToList(),
                Sell = book.Sell.Select(o => o.Copy()).ToList() };
        }
        finally { gate.Release(); }
    }

    /// <summary>
    /// Gets order books for multiple items at once
    /// </summary>
    /// <param name="itemTags">List of item tags to lookup</param>
    /// <returns>Dictionary mapping item tags to their order books</returns>
    public async Task<Dictionary<string, OrderBook>> GetOrderBooks(List<string> itemTags)
    {
        var result = new Dictionary<string, OrderBook>();
        foreach (var itemTag in itemTags)
        {
            result[itemTag] = await GetOrderBook(itemTag);
        }
        return result;
    }

    /// <summary>
    /// Updates the in-memory order book with external data.
    /// Validates timestamp against Kafka data and ignores if older or in the future.
    /// </summary>
    /// <param name="update">The order book update</param>
    /// <returns>True if the update was applied, false if it was ignored</returns>
    public async Task<bool> UpdateOrderBook(OrderBookUpdate update)
    {
        using var span = BazaarTelemetry.Source.StartActivity("bazaar.observe.price");
        span?.SetTag("bazaar.item_tag", update.ItemTag);
        span?.SetTag("bazaar.observed_at", update.Timestamp.ToString("O"));
        if (!IsReady || update.Timestamp < DateTime.UtcNow.AddSeconds(-10))
        {
            BazaarTelemetry.Observation(logger, "direct", update.ItemTag, update.Timestamp, !IsReady ? "loading" : "expired");
            return false;
        }
        var started = Stopwatch.GetTimestamp();
        var gate = itemLocks.GetOrAdd(update.ItemTag, _ => new(1));
        await gate.WaitAsync();
        try
        {
            var now = DateTime.UtcNow;
            var reason = update.Timestamp < now.AddSeconds(-10) ? "expired"
                : update.Timestamp > now ? "future"
                : lastKafkaUpdateTime.TryGetValue(update.ItemTag, out var last) && update.Timestamp <= last ? "out_of_order" : null;
            if (reason != null)
            {
                BazaarTelemetry.Observation(logger, "direct", update.ItemTag, update.Timestamp, reason);
                return false;
            }
            await ApplySide(update.ItemTag, update.BuyOrders, false, update.Timestamp, false);
            await ApplySide(update.ItemTag, update.SellOrders, true, update.Timestamp, false);
            lastKafkaUpdateTime[update.ItemTag] = update.Timestamp;
            BazaarTelemetry.Observation(logger, "direct", update.ItemTag, update.Timestamp, "applied");
            BazaarTelemetry.Matched("direct", started, update.Timestamp);
            return true;
        }
        finally { gate.Release(); }
    }

    public async Task<bool> ObserveInstantBuy(InstantBuyObservation buy)
    {
        using var span = BazaarTelemetry.Source.StartActivity("bazaar.observe.instant_buy");
        span?.SetTag("bazaar.item_tag", buy.ItemTag);
        var started = Stopwatch.GetTimestamp();
        var gate = itemLocks.GetOrAdd(buy.ItemTag, _ => new(1));
        await gate.WaitAsync();
        try
        {
            var now = DateTime.UtcNow;
            var reason = !IsReady ? "loading" : buy.Timestamp < now.AddSeconds(-10) ? "expired"
                : buy.Timestamp > now ? "future"
                : lastKafkaUpdateTime.TryGetValue(buy.ItemTag, out var last) && buy.Timestamp <= last ? "out_of_order" : null;
            if (reason != null)
            {
                BazaarTelemetry.Observation(logger, "instant_buy", buy.ItemTag, buy.Timestamp, reason);
                return false;
            }
            var book = cache.GetValueOrDefault(buy.ItemTag, new());
            var levels = book.Sell.Where(o => !o.IsExpired && o.Timestamp <= buy.Timestamp
                    && o.Timestamp > buy.Timestamp.AddDays(-7))
                .GroupBy(o => Math.Round(o.PricePerUnit, 1)).OrderBy(g => g.Key)
                .Select(g => new OrderEntry { PricePerUnit = g.Key, Amount = g.Sum(o => o.Amount - o.Filled) }).ToList();
            var remaining = buy.Amount;
            double cost = 0;
            foreach (var level in levels)
            {
                var taken = Math.Min(remaining, level.Amount);
                cost += taken * level.PricePerUnit;
                level.Amount -= taken;
                remaining -= taken;
            }
            // Only allocate when the known book can explain the trade's quantity AND total price.
            // A chat receipt doesn't identify individual sellers, so these remain estimates.
            if (remaining != 0 || Math.Abs(cost - buy.Coins) > .11)
            {
                logger.LogDebug("Instant buy book mismatch for {ItemTag}: amount {Amount}, coins {Coins}, unallocated {Remaining}, known cost {Cost}",
                    buy.ItemTag, buy.Amount, buy.Coins, remaining, cost);
                BazaarTelemetry.Observation(logger, "instant_buy", buy.ItemTag, buy.Timestamp, "book_mismatch");
                return false;
            }
            await ApplySide(buy.ItemTag, levels, true, buy.Timestamp, false, instantBuy: true);
            lastKafkaUpdateTime[buy.ItemTag] = buy.Timestamp;
            BazaarTelemetry.Observation(logger, "instant_buy", buy.ItemTag, buy.Timestamp, "applied");
            BazaarTelemetry.Matched("instant_buy", started, buy.Timestamp);
            return true;
        }
        finally { gate.Release(); }
    }

    // Public observations are aggregate price levels. Match decreases against the FIFO queue;
    // never replace a player's original order amount with the aggregate amount at that price.
    private async Task ApplySide(string tag, List<OrderEntry> incoming, bool isSell, DateTime timestamp, bool fullSummary, bool instantBuy = false, int bestLevelOrders = 0)
    {
        if (incoming == null || incoming.Count == 0 && !fullSummary)
            return;
        var changed = new Dictionary<string, OrderEntry>();
        var book = cache.GetOrAdd(tag, _ => new());
        var side = isSell ? book.Sell : book.Buy;
        side.RemoveAll(o => o.UserId == null && o.Timestamp < DateTime.UtcNow.AddDays(-7));
        var levels = incoming.GroupBy(o => Math.Round(o.PricePerUnit, 1))
            .ToDictionary(g => g.Key, g => Math.Max(0, g.Sum(o => o.Amount)));
        var min = levels.Keys.DefaultIfEmpty(double.MaxValue).Min();
        var max = levels.Keys.DefaultIfEmpty(double.MinValue).Max();
        var positivePrices = levels.Where(p => p.Value > 0).Select(p => p.Key);
        var bestPrice = isSell ? positivePrices.DefaultIfEmpty(double.MinValue).Min()
            : positivePrices.DefaultIfEmpty(double.MaxValue).Max();
        bool PricePassed(double price) => isSell ? price < bestPrice : price > bestPrice;
        var queues = side.Where(o => o.Timestamp <= timestamp && (o.UserId == null || o.Timestamp > timestamp.AddDays(-7))).ToLookup(o => Math.Round(o.PricePerUnit, 1));
        var covered = queues.Select(group => group.Key)
            .Where(price => fullSummary ? (isSell ? price <= max : price >= min) || levels.Count == 0
                : price >= min && price <= max || PricePassed(price));
        foreach (var price in levels.Keys.Union(covered).ToList())
        {
            var queue = queues[price].OrderBy(o => o.Timestamp).ToList();
            var delta = levels.GetValueOrDefault(price) - queue.Sum(o => o.Amount - o.Filled);
            if (delta != 0 && logger.IsEnabled(LogLevel.Trace))
                logger.LogTrace("Bazaar level {ItemTag} sell {IsSell}, price {Price}: observed {Quantity}, remaining change {Delta}, queue entries {QueueCount}, at {ObservedAt:o}; TraceId {TraceId}",
                    tag, isSell, price, levels.GetValueOrDefault(price), delta, queue.Count, timestamp, Activity.Current?.TraceId.ToString());
            if (delta > 0)
            {
                // Preserve the queue position of older liquidity when new orders arrive.
                await AddOrderInternal(new OrderEntry { ItemId = tag, IsSell = isSell,
                    PricePerUnit = price, Amount = delta, Timestamp = timestamp }, publish: false);
            }
            else if (delta < 0)
            {
                foreach (var order in queue)
                {
                    var filled = Math.Min(-delta, order.Amount - order.Filled);
                    if (filled == 0)
                        continue;
                    delta += filled;
                    if (logger.IsEnabled(LogLevel.Trace))
                        logger.LogTrace("Bazaar FIFO allocation {OrderId}: {Allocation}, remaining decrease {RemainingDecrease}, at {ObservedAt:o}; TraceId {TraceId}",
                            OrderId(order), filled, -delta, timestamp, Activity.Current?.TraceId.ToString());
                    if (order.UserId == null)
                    {
                        order.Amount -= filled;
                        if (order.Amount == 0)
                            side.Remove(order);
                    }
                    else
                    {
                        var before = order.Filled;
                        var previousEstimate = order.IsEstimate;
                        order.Filled += filled;
                        StampFill(order, before, timestamp);
                        order.IsEstimate = true;
                        marketFillTimes[OrderId(order)] = timestamp;
                        if (order.Filled == order.Amount)
                            side.Remove(order);
                        changed[OrderId(order)] = order;
                        BazaarTelemetry.Transition(logger, order, before, previousEstimate, instantBuy ? "instant_buy" : "market_decrease", timestamp);
                    }
                    if (delta == 0)
                        break;
                }
            }
        }
        foreach (var order in IndexedOrders(ordersByItem, tag).Where(o => o.IsSell == isSell
            && !o.IsExpired && o.Timestamp > timestamp.AddDays(-7) && o.Timestamp <= timestamp && (o.Filled < o.Amount || o.IsEstimate != false)
            && !instantBuy && PricePassed(Math.Round(o.PricePerUnit, 1))
            && !LikelyOwnLevel(o, bestPrice, levels.GetValueOrDefault(bestPrice), bestLevelOrders)).ToList())
        {
            var before = order.Filled;
            var previousEstimate = order.IsEstimate;
            order.Filled = order.Amount;
            StampFill(order, before, timestamp);
            order.IsEstimate = false;
            marketFillTimes[OrderId(order)] = timestamp;
            side.Remove(order);
            changed[OrderId(order)] = order;
            BazaarTelemetry.Transition(logger, order, before, previousEstimate, "price_passed", timestamp);
        }
        var topChanges = RefreshTopOrders(tag, isSell);
        if (changed.Count == 0 && topChanges.Count == 0)
            return;
        // Persist fill changes only; publish price-position changes even without new fills.
        // Keep the item lock until publication so a newer observation cannot overtake it.
        await Parallel.ForEachAsync(changed.Values, LedgerConcurrency, async (order, _) => await UpdateInDb(order));
        await Parallel.ForEachAsync(changed.Values.Concat(topChanges).DistinctBy(o => o.UserId), LedgerConcurrency,
            async (order, _) => await PublishOrders(order));
    }

    /// <summary>
    /// Player orders can be registered with a price slightly below the real one (the mod reconstructs it
    /// from the chat total). The observed best level is then the order itself, not a price pass.
    /// Tolerance: the total-coins rounding (1 coin plus tax gross-up, ~1.02 coins) spread over the amount,
    /// never less than the 0.1 level grid. The level must also have room for the order's total amount next to its other
    /// orders (at least one item each, levelOrders 0 = unknown). Compared to Amount, not remaining: the FIFO estimate has usually already
    /// marked the order filled when this runs. A really filled order with a shared level right behind it stays an estimate
    /// until chat, the orders menu or a further price move confirms it.
    /// </summary>
    internal static bool LikelyOwnLevel(OrderEntry order, double bestPrice, int levelAmount, int levelOrders)
    {
        var tolerance = Math.Max(0.1, 1.02 / Math.Max(1, order.Amount));
        var fits = levelOrders == 1 ? levelAmount == order.Amount : levelAmount - Math.Max(0, levelOrders - 1) >= order.Amount;
        return fits && Math.Abs(bestPrice - order.PricePerUnit) <= tolerance + 1e-9;
    }

    // Called under the item lock, once per completed side update. This is transient market
    // state: do not persist it or reuse the one-shot outbid notification flag.
    private List<OrderEntry> RefreshTopOrders(string tag, bool isSell)
    {
        var changed = new List<OrderEntry>();
        if (!ordersByItem.TryGetValue(tag, out var owned) || owned.IsEmpty || !cache.TryGetValue(tag, out var book))
            return changed;
        var expiry = DateTime.UtcNow.AddDays(-7);
        var side = isSell ? book.Sell : book.Buy;
        var prices = side.Where(o => !o.IsExpired && o.Filled < o.Amount && o.Timestamp > expiry)
            .Select(o => Math.Round(o.PricePerUnit, 1));
        var best = isSell ? prices.DefaultIfEmpty(double.PositiveInfinity).Min()
            : prices.DefaultIfEmpty(double.NegativeInfinity).Max();
        foreach (var order in owned.Select(p => p.Value).Where(o => o.IsSell == isSell))
        {
            bool? top = !order.IsExpired && order.Filled < order.Amount && order.Timestamp > expiry
                ? Math.Round(order.PricePerUnit, 1) == best : null;
            if (order.IsTopOrder == top)
                continue;
            order.IsTopOrder = top;
            changed.Add(order);
            logger.LogDebug("Bazaar top price changed for {OrderId}: {IsTopOrder}, best price {BestPrice}",
                OrderId(order), top, best);
        }
        return changed;
    }

    public async Task AddOrder(OrderEntry order, bool observed = false, DateTime? observedAt = null)
    {
        var gate = itemLocks.GetOrAdd(order.ItemId, _ => new(1));
        await gate.WaitAsync();
        try { await AddOrderInternal(order, observed, observedAt); }
        finally { gate.Release(); }
    }

    private async Task AddOrderInternal(OrderEntry order, bool observed = false, DateTime? observedAt = null, bool publish = true)
    {
        if (order.Amount <= 0)
            return;
        var previous = PrepareOrder(order, observed, observedAt);
        if (order.UserId != null)
            await InsertToDb(order);
        await ApplyOrder(order, previous, observed, observedAt, publish);
    }

    // Keep the item lock from reconciliation through persistence and publication.
    private (OrderEntry Existing, bool ClearMarketFill) PrepareOrder(OrderEntry order, bool observed, DateTime? observedAt)
    {
        order.Timestamp = DatabaseTime(order.Timestamp);
        order.Filled = Math.Clamp(order.Filled, 0, order.Amount);
        order.IsEstimate = false; // Chat and personal order views are direct observations.
        order.FilledAt = null; // Only this service decides when an order was filled; never trust the caller.
        order.IsExpired |= order.UserId != null && order.Timestamp <= DateTime.UtcNow.AddDays(-7);
        OrderEntry existing = null;
        var clearMarketFill = false;
        if (order.UserId != null)
        {
            if (ordersByItem.TryGetValue(order.ItemId, out var owned) && owned.TryGetValue(OrderId(order), out existing))
            {
                order.IsExpired |= existing.IsExpired;
                order.ClosedAt = existing.ClosedAt ?? order.ClosedAt;
                if ((!observed || existing.ClosedAt.HasValue) && existing.Claimed.HasValue)
                    order.Claimed = Math.Max(order.Claimed ?? 0, existing.Claimed.Value);
                else
                    order.Claimed ??= existing.Claimed;
                if (existing.ClosedAt.HasValue && order.Claimed > (existing.Claimed ?? 0))
                {
                    var claimedAt = observedAt ?? DateTime.UtcNow;
                    if (claimedAt > order.ClosedAt.Value) order.ClosedAt = claimedAt;
                }
                var newerMarketFill = observedAt.HasValue && marketFillTimes.TryGetValue(OrderId(order), out var marketTime)
                    && observedAt.Value < marketTime;
                if (((!observed || existing.ClosedAt.HasValue) && order.Filled < existing.Filled) || !order.IsExpired && newerMarketFill)
                {
                    logger.LogDebug("Preserving newer fill for order {OrderId}; incoming {IncomingFilled}, current {Filled}, observation {ObservedAt}; TraceId {TraceId}",
                        OrderId(order), order.Filled, existing.Filled, observedAt, Activity.Current?.TraceId.ToString());
                    order.Filled = existing.Filled;
                    order.IsEstimate = existing.IsEstimate;
                }
                clearMarketFill = order.IsExpired || observedAt.HasValue && !newerMarketFill;
                order.HasBeenNotified = existing.HasBeenNotified;
                order.IsTopOrder = existing.IsTopOrder;
                order.FilledAt = existing.FilledAt;
            }
            if (order.Claimed >= order.Amount && !order.ClosedAt.HasValue)
                order.ClosedAt = DateTime.UtcNow;
            order.Filled = Math.Max(order.Filled, order.Claimed ?? 0);
            if (existing != null)
                StampFill(order, existing.Filled, observedAt ?? DateTime.UtcNow);
            order.IsExpired |= order.ClosedAt.HasValue;
        }
        return (existing, clearMarketFill);
    }

    private async Task ApplyOrder(OrderEntry order, (OrderEntry Existing, bool ClearMarketFill) previous,
        bool observed, DateTime? observedAt, bool publish)
    {
        var existing = previous.Existing;
        var created = existing == null && order.UserId != null;
        var book = cache.GetOrAdd(order.ItemId, _ => new());
        var side = order.IsSell ? book.Sell : book.Buy;
        if (order.UserId != null)
        {
            if (existing != null)
                side.Remove(existing);
            else if (!order.IsExpired)
                ReplaceAnonymous(side, order);
            if (previous.ClearMarketFill)
                marketFillTimes.TryRemove(OrderId(order), out _);
            IndexOrder(order);
        }
        var outbidOrders = !observed && (created || order.UserId == null) && !order.IsExpired && order.Filled < order.Amount ? book.GetAllOutbidOrders(order) : new List<OrderEntry>();
        if (!order.IsExpired && order.Filled < order.Amount)
            side.Add(order);
        if (order.UserId != null)
        {
            var before = existing?.Filled ?? 0;
            var previousEstimate = existing?.IsEstimate;
            var previousExpired = existing?.IsExpired ?? false;
            if (created || before != order.Filled || previousEstimate != order.IsEstimate || previousExpired != order.IsExpired)
                BazaarTelemetry.Transition(logger, order, before, previousEstimate, created ? "registered" : observed ? "personal_view" : "chat", observedAt ?? DateTime.UtcNow);
        }
        if (publish)
        {
            var changed = RefreshTopOrders(order.ItemId, order.IsSell);
            if (order.UserId != null)
                changed.Insert(0, order);
            await Parallel.ForEachAsync(changed.Where(o => !observed || o.UserId != order.UserId)
                .DistinctBy(o => o.UserId), LedgerConcurrency,
                async (affected, _) => await PublishOrders(affected, affected.UserId == order.UserId && created && order.Filled == 0));
        }
        foreach (var outbid in outbidOrders)
        {
            await SendOutbidNotification(order, outbid);
            outbid.HasBeenNotified = true;
            await UpdateInDb(outbid);
        }
    }

    private static void ReplaceAnonymous(List<OrderEntry> side, OrderEntry order)
    {
        // A late chat/description or startup load can identify liquidity already in the book.
        var remaining = order.Amount - order.Filled;
        foreach (var anonymous in side.Where(o => o.UserId == null && o.Timestamp >= order.Timestamp
            && Math.Round(o.PricePerUnit, 1) == Math.Round(order.PricePerUnit, 1)).ToList())
        {
            var replaced = Math.Min(anonymous.Amount, remaining);
            anonymous.Amount -= replaced;
            remaining -= replaced;
            if (anonymous.Amount == 0)
                side.Remove(anonymous);
            if (remaining == 0)
                break;
        }
    }

    private async Task SendOutbidNotification(OrderEntry newOrder, OrderEntry outbid)
    {
        // Skip notification if the outbid order doesn't have a valid UserId
        if (string.IsNullOrEmpty(outbid.UserId))
        {
            logger.LogWarning($"order book: Skipping outbid notification - outbid order has no UserId for {newOrder.ItemId}");
            return;
        }

        var gray = "§7";
        var green = "§a";
        var red = "§c";
        var aqua = "§b";
        var kind = newOrder.IsSell ? "sell" : "buy";
        var action = newOrder.IsSell ? "undercut" : "outbid";
        var differencePrefix = newOrder.IsSell ? "-" : "+";
        var names = await itemsApi.ItemNamesGetAsync();
        var name = names?.Where(n => n.Tag == newOrder.ItemId).FirstOrDefault()?.Name;
        var differenceAmount = Math.Round(Math.Abs(outbid.PricePerUnit - newOrder.PricePerUnit), 1);

        var undercutBySelf = outbid.UserId == newOrder.UserId;
        await messageApi.MessageSendUserIdPostAsync(outbid.UserId, new()
        {
            Summary = $"You were {action}",
            Message = $"{gray}Your {green}{kind}{gray}-order for {aqua}{outbid.Amount:N0}x {name ?? "item"}{gray} has been {red}{action}{gray} by an order of {aqua}{newOrder.Amount:N0}x{gray} "
             + $"at {green}{Math.Round(newOrder.PricePerUnit, 1):N1}{gray} per unit ({differencePrefix}{differenceAmount.ToString("N1")}).{(undercutBySelf ? " You undercut your own order!" : string.Empty)}",
            Reference = $"{outbid.Amount:N0}{outbid.ItemId}{Math.Round(outbid.PricePerUnit, 1):N1}{outbid.Timestamp.Ticks}".Truncate(32),
            SourceType = "bazaar",
            SourceSubId = "outbid"
        });
        logger.LogInformation($"order book: User {outbid.UserId} was {action} by {newOrder.UserId} for {newOrder.ItemId} {newOrder.Amount}x {newOrder.PricePerUnit}");
    }

    protected virtual async Task UpdateInDb(OrderEntry order)
    {
        if (order.UserId == null)
            return;
        var stamped = order.FilledAt.HasValue;
        var row = orderBookTable.Where(o => o.ItemId == order.ItemId && o.Timestamp == order.Timestamp && o.UserId == order.UserId);
        // This partial update only includes filled_at once it is known, so unfilled orders never write it
        await Persist(order, "update", () => (stamped
            ? row.Select(o => new OrderEntry { HasBeenNotified = order.HasBeenNotified, Filled = order.Filled, IsEstimate = order.IsEstimate, FilledAt = order.FilledAt })
            : row.Select(o => new OrderEntry { HasBeenNotified = order.HasBeenNotified, Filled = order.Filled, IsEstimate = order.IsEstimate }))
            .Update().ExecuteAsync());
    }

    /// <summary>
    /// Records when this service saw the order go from not fully filled (<paramref name="before"/>) to fully filled.
    /// Rows that were already filled when first loaded or observed stay null.
    /// </summary>
    internal static bool StampFill(OrderEntry order, int before, DateTime? now = null)
    {
        if (order.FilledAt.HasValue || order.Amount <= 0 || before >= order.Amount || order.Filled < order.Amount)
            return false;
        order.FilledAt = DatabaseTime(now ?? DateTime.UtcNow);
        return true;
    }

    internal class InvalidHistoryCursorException(Exception inner) : Exception("Invalid paging state", inner);

    internal record HistoryPage(List<OrderHistoryEntry> Items, byte[] PagingState);

    internal const int HistoryMaxPageSize = 5000;
    internal static readonly TimeSpan HistoryMaxAge = TimeSpan.FromDays(8);

    /// <summary>Fetches one page of an item's partition from <paramref name="since"/> on; the seam allows tests to fake pages.</summary>
    protected virtual async Task<(IEnumerable<OrderEntry> Rows, byte[] PagingState)> FetchHistoryPageAsync(string itemTag, DateTime since, int pageSize, byte[] pagingState)
    {
        // Single partition, clustering range on timestamp; player_name is deliberately not selected.
        var query = orderBookTable.Where(o => o.ItemId == itemTag && o.Timestamp >= since)
            .Select(o => new OrderEntry
            {
                ItemId = o.ItemId, Timestamp = o.Timestamp, UserId = o.UserId, IsSell = o.IsSell,
                PricePerUnit = o.PricePerUnit, Amount = o.Amount, Filled = o.Filled, Claimed = o.Claimed,
                IsExpired = o.IsExpired, ClosedAt = o.ClosedAt, IsEstimate = o.IsEstimate, FilledAt = o.FilledAt
            });
        query.SetPageSize(pageSize);
        query.SetAutoPage(false);
        query.SetConsistencyLevel(ConsistencyLevel.LocalOne);
        if (pagingState != null && pagingState.Length != 0)
            query.SetPagingState(pagingState);
        var page = await query.ExecutePagedAsync().ConfigureAwait(false);
        return (page.ToList(), page.PagingState);
    }

    /// <summary>
    /// One page of every stored order for the item placed at or after <paramref name="since"/>, including
    /// closed, expired and claimed ones. Never exposes player names.
    /// </summary>
    internal async Task<HistoryPage> GetHistoryPage(string itemTag, DateTime since, int pageSize, byte[] pagingState)
    {
        (IEnumerable<OrderEntry> Rows, byte[] PagingState) page;
        try { page = await FetchHistoryPageAsync(itemTag, DatabaseTime(since), pageSize, pagingState).ConfigureAwait(false); }
        catch (Exception e) when (pagingState is { Length: > 0 } && e is InvalidQueryException or ProtocolErrorException or ArgumentException)
        {
            throw new InvalidHistoryCursorException(e);
        }
        var (rows, next) = page;
        var items = rows.Select(o => new OrderHistoryEntry
        {
            Timestamp = DateTime.SpecifyKind(o.Timestamp, DateTimeKind.Utc),
            UserId = o.UserId,
            IsSell = o.IsSell,
            PricePerUnit = o.PricePerUnit,
            Amount = o.Amount,
            Filled = o.Filled,
            Claimed = o.Claimed,
            IsExpired = o.IsExpired || o.ClosedAt.HasValue || o.Timestamp <= DateTime.UtcNow.AddDays(-7),
            ClosedAt = o.ClosedAt,
            IsEstimate = o.IsEstimate,
            FilledAt = o.FilledAt,
        }).ToList();
        return new HistoryPage(items, next != null && next.Length != 0 ? next : null);
    }

    private CqlInsert<OrderEntry> Insert(OrderEntry order)
    {
        var insert = orderBookTable.Insert(order);
        insert.SetTTL(60 * 60 * 24 * 7);
        return insert;
    }

    protected virtual Task InsertToDb(OrderEntry order) =>
        Persist(order, "insert", () => Insert(order).ExecuteAsync());

    protected virtual Task InsertBatch(OrderEntry[] orders)
    {
        var batch = new BatchStatement().SetBatchType(BatchType.Unlogged);
        batch.SetRoutingValues(orders[0].ItemId);
        foreach (var order in orders)
            batch.Add(Insert(order));
        return Persist(orders[0], "insert", () => sessionContainer.Session.ExecuteAsync(batch));
    }

    public async Task BazaarPull(BazaarPull pull)
    {
        using var span = BazaarTelemetry.Source.StartActivity("bazaar.observe.market", ActivityKind.Consumer);
        span?.SetTag("bazaar.observed_at", pull.Timestamp.ToString("O"));
        if (!IsReady)
        {
            BazaarTelemetry.Observation(logger, "kafka", null, pull.Timestamp, "loading");
            return;
        }
        var started = Stopwatch.GetTimestamp();
        // Collect all item tags currently in this bazaar pull
        var currentBazaarItems = new HashSet<string>(pull.Products.Select(p => p.ProductId));

        await Parallel.ForEachAsync(pull.Products, async (product, cancellation) =>
        {
            var gate = itemLocks.GetOrAdd(product.ProductId, _ => new(1));
            await gate.WaitAsync(cancellation);
            try
            {
                if (lastKafkaUpdateTime.TryGetValue(product.ProductId, out var last) && pull.Timestamp <= last)
                {
                    BazaarTelemetry.Observation(logger, "kafka", product.ProductId, pull.Timestamp, "out_of_order");
                    return;
                }
                await ApplySide(product.ProductId, product.BuySummery.Select(o => new OrderEntry
                    { PricePerUnit = o.PricePerUnit, Amount = o.Amount }).ToList(), true, pull.Timestamp, true,
                    bestLevelOrders: product.BuySummery.MinBy(o => o.PricePerUnit)?.Orders ?? 0);
                await ApplySide(product.ProductId, product.SellSummary.Select(o => new OrderEntry
                    { PricePerUnit = o.PricePerUnit, Amount = o.Amount }).ToList(), false, pull.Timestamp, true,
                    bestLevelOrders: product.SellSummary.MaxBy(o => o.PricePerUnit)?.Orders ?? 0);
                lastKafkaUpdateTime[product.ProductId] = pull.Timestamp;
                BazaarTelemetry.Observation(logger, "kafka", product.ProductId, pull.Timestamp, "applied");
            }
            finally { gate.Release(); }
        });

        foreach (var closed in AllUserOrders.Where(o => o.ClosedAt <= DateTime.UtcNow - ClosedRetention).ToList())
            await RemoveOrder(closed.ItemId, closed.UserId, closed.Timestamp, expiredHistory: closed);

        var itemsToRemove = lastBazaarItems.Except(currentBazaarItems).ToHashSet();
        foreach (var order in AllUserOrders.Where(o => !o.ClosedAt.HasValue && itemsToRemove.Contains(o.ItemId)).ToList())
            await RemoveOrder(order.ItemId, order.UserId, order.Timestamp);

        // Seven days ends matching, not ownership: expired orders can still contain unclaimed
        // items/coins. Keep them in the personal ledger until a claim or personal view removes them.
        var expiry = DateTime.UtcNow.AddDays(-7);
        var expiredItems = AllUserOrders.Where(o => !o.IsExpired && o.Timestamp <= expiry)
            .Select(o => o.ItemId).Distinct().ToList();
        foreach (var itemTag in expiredItems)
        {
            var gate = itemLocks.GetOrAdd(itemTag, _ => new(1));
            await gate.WaitAsync();
            try
            {
                foreach (var order in IndexedOrders(ordersByItem, itemTag).Where(o => !o.IsExpired && o.Timestamp <= expiry))
                {
                    order.IsExpired = true;
                    order.IsTopOrder = null;
                    if (cache.TryGetValue(itemTag, out var book))
                        book.Remove(order);
                    marketFillTimes.TryRemove(OrderId(order), out _);
                    await InsertToDb(order);
                    BazaarTelemetry.Transition(logger, order, order.Filled, order.IsEstimate, "expired", DateTime.UtcNow);
                    await PublishOrders(order);
                }
            }
            finally { gate.Release(); }
        }
        foreach (var itemTag in itemsToRemove)
            cache.TryRemove(itemTag, out _);

        // Update last bazaar items for next pull
        lastBazaarItems = currentBazaarItems;
        BazaarTelemetry.Matched("kafka", started, pull.Timestamp);
    }

    public async Task MarkOrderFilled(string itemTag, string userId, double pricePerUnit, int amount)
    {
        var gate = itemLocks.GetOrAdd(itemTag, _ => new(1));
        await gate.WaitAsync();
        try
        {
            foreach (var order in IndexedOrders(ordersByItem, itemTag).Where(o => o.UserId == userId && !o.IsExpired
                && Math.Round(o.PricePerUnit, 1) == Math.Round(pricePerUnit, 1) && o.Amount == amount).ToList())
            {
                var before = order.Filled;
                var previousEstimate = order.IsEstimate;
                order.Filled = order.Amount;
                order.IsEstimate = false;
                cache[itemTag].Remove(order);
                await UpdateInDb(order);
                if (before != order.Filled || previousEstimate != false)
                    BazaarTelemetry.Transition(logger, order, before, previousEstimate, "legacy_confirmed", DateTime.UtcNow);
                var changed = RefreshTopOrders(itemTag, order.IsSell);
                changed.Add(order);
                await Parallel.ForEachAsync(changed.DistinctBy(o => o.UserId), LedgerConcurrency,
                    async (affected, _) => await PublishOrders(affected));
            }
        }
        finally { gate.Release(); }
    }

    public async Task RemoveOrder(string itemTag, string userId, DateTime timestamp, bool publish = true, OrderEntry expiredHistory = null)
    {
        timestamp = DatabaseTime(timestamp);
        var gate = itemLocks.GetOrAdd(itemTag, _ => new(1));
        await gate.WaitAsync();
        try
        {
            if (!ordersLoaded)
                removedDuringLoad[(itemTag, userId, timestamp)] = 0;
            var orders = IndexedOrders(ordersByItem, itemTag).Where(o => o.UserId == userId && o.Timestamp == timestamp).ToList();
            // A live update may have replaced the row between the retention scan and this lock.
            if (expiredHistory != null)
            {
                orders.RemoveAll(o => !ReferenceEquals(o, expiredHistory) || !(o.ClosedAt <= DateTime.UtcNow - ClosedRetention));
                if (orders.Count == 0)
                    return;
            }
            // Older clients still delete orders without first sending cumulative claim evidence.
            // Retain only what is actually known; disappearance never implies a claim.
            if (orders.Count == 0)
                await RemoveFromDb(new OrderEntry { ItemId = itemTag, UserId = userId, Timestamp = timestamp });
            foreach (var order in orders)
            {
                var id = OrderId(order);
                marketFillTimes.TryRemove(id, out _);
                if (order.ClosedAt <= DateTime.UtcNow - ClosedRetention)
                {
                    // Closed rows have a seven-day TTL. The market sweep only needs to evict the cache.
                    if (expiredHistory == null)
                        await RemoveFromDb(order);
                    ordersByItem[itemTag].TryRemove(id, out _);
                    ordersByUser[userId].TryRemove(id, out _);
                }
                else if (!order.ClosedAt.HasValue)
                {
                    var closed = order.Copy();
                    closed.ClosedAt = DateTime.UtcNow;
                    closed.IsExpired = true;
                    closed.IsTopOrder = null;
                    await InsertToDb(closed);
                    IndexOrder(closed);
                    BazaarTelemetry.Transition(logger, closed, order.Filled, order.IsEstimate, "closed", closed.ClosedAt.Value);
                }
                if (cache.TryGetValue(itemTag, out var book)) book.Remove(order);
                var changed = RefreshTopOrders(itemTag, order.IsSell);
                if (publish)
                    changed.Add(order);
                await Parallel.ForEachAsync(changed.Where(o => publish || o.UserId != userId).DistinctBy(o => o.UserId),
                    LedgerConcurrency, async (affected, _) => await PublishOrders(affected));
            }
        }
        finally { gate.Release(); }
    }

    public async Task ObservePlayerOrders(PlayerOrderObservation observation)
    {
        using var span = BazaarTelemetry.Source.StartActivity("bazaar.observe.player");
        span?.SetTag("bazaar.user_id", observation.UserId);
        span?.SetTag("bazaar.observed_at", observation.Timestamp.ToString("O"));
        var started = Stopwatch.GetTimestamp();
        var player = $"{observation.UserId}:{observation.PlayerName}";
        var gate = playerLocks.GetOrAdd(player, _ => new(1));
        await gate.WaitAsync();
        try
        {
            if (playerObservationTimes.TryGetValue(player, out var last) && observation.Timestamp <= last)
            {
                logger.LogDebug("Ignored stale personal view for {UserId}/{PlayerName}: {ObservedAt:o} <= {LatestObservation:o}; TraceId {TraceId}",
                    observation.UserId, observation.PlayerName, observation.Timestamp, last, Activity.Current?.TraceId.ToString());
                return;
            }
            // Ownership comes from authenticated player state, never from item lore.
            await Parallel.ForEachAsync(observation.Orders.GroupBy(o => o.ItemId), LedgerConcurrency, async (orders, _) =>
            {
                var gate = itemLocks.GetOrAdd(orders.Key, _ => new(1));
                // Keep the item available to market updates between bounded, single-partition writes.
                foreach (var chunk in orders.Where(o => o.Amount > 0).Chunk(16))
                {
                    await gate.WaitAsync();
                    try
                    {
                        foreach (var order in chunk)
                        {
                            order.UserId = observation.UserId;
                            order.PlayerName = observation.PlayerName;
                        }
                        // The storage key omits the side and truncates timestamps to milliseconds.
                        if (chunk.Length == 1 || chunk.DistinctBy(o => DatabaseTime(o.Timestamp)).Count() != chunk.Length)
                        {
                            foreach (var order in chunk)
                                await AddOrderInternal(order, true, observation.Timestamp);
                            continue;
                        }
                        var previous = chunk.Select(order => PrepareOrder(order, true, observation.Timestamp)).ToArray();
                        await InsertBatch(chunk);
                        for (var i = 0; i < chunk.Length; i++)
                            await ApplyOrder(chunk[i], previous[i], true, observation.Timestamp, true);
                    }
                    finally { gate.Release(); }
                }
            });
            var present = observation.Orders.Select(OrderId).ToHashSet();
            if (observation.RetainedOrders != null)
                present.UnionWith(observation.RetainedOrders.Select(o =>
                    OrderId(observation.UserId, o.ItemId, DatabaseTime(o.Timestamp), o.IsSell)));
            var removed = IndexedOrders(ordersByUser, observation.UserId).Where(o => o.PlayerName == observation.PlayerName && o.Timestamp <= observation.Timestamp
                && !o.ClosedAt.HasValue && !present.Contains(OrderId(o))).ToList();
            await Parallel.ForEachAsync(removed, LedgerConcurrency,
                async (order, _) => await RemoveOrder(order.ItemId, order.UserId, order.Timestamp, publish: false));
            await PublishOrders(new() { UserId = observation.UserId, PlayerName = observation.PlayerName });
            playerObservationTimes[player] = observation.Timestamp;
            BazaarTelemetry.Matched("personal", started, observation.Timestamp);
            var elapsed = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            logger.Log(elapsed > 1000 ? LogLevel.Information : LogLevel.Debug,
                "Reconciled {OrderCount} orders for {UserId}/{PlayerName} at {ObservedAt:o} in {ElapsedMs} ms, observation age {AgeMs} ms; TraceId {TraceId}",
                observation.Orders.Count, observation.UserId, observation.PlayerName, observation.Timestamp, elapsed,
                (DateTime.UtcNow - observation.Timestamp).TotalMilliseconds, Activity.Current?.TraceId.ToString());
        }
        finally { gate.Release(); }
    }

    protected virtual async Task RemoveFromDb(OrderEntry item)
    {
        if (item.UserId == null)
            return;
        await Persist(item, "delete", () => orderBookTable.Where(o => o.ItemId == item.ItemId && o.Timestamp == item.Timestamp && o.UserId == item.UserId).Delete().ExecuteAsync());
    }

    private async Task Persist(OrderEntry order, string operation, Func<Task> write)
    {
        using var span = BazaarTelemetry.Source.StartActivity("bazaar.persist");
        span?.SetTag("bazaar.order_id", OrderId(order));
        span?.SetTag("db.operation.name", operation);
        try { await write(); }
        catch (Exception e)
        {
            BazaarTelemetry.PersistenceFailures.WithLabels(operation).Inc();
            span?.SetStatus(ActivityStatusCode.Error, e.GetType().Name);
            logger.LogError(e, "Bazaar ledger {Operation} failed for {OrderId}; TraceId {TraceId}",
                operation, OrderId(order), Activity.Current?.TraceId.ToString());
            throw;
        }
    }

    /// <summary>
    /// Marks old orders as notified on restart to prevent spam.
    /// Only the top order (best price) per item can still be notified.
    /// </summary>
    private async Task MarkOldOrdersAsNotified()
    {
        foreach (var entry in cache)
        {
            var gate = itemLocks.GetOrAdd(entry.Key, _ => new(1));
            await gate.WaitAsync();
            try
            {
                foreach (var side in new[] { entry.Value.Buy, entry.Value.Sell })
                {
                    var tracked = side.Where(o => o.UserId != null)
                        .OrderBy(o => o.IsSell ? o.PricePerUnit : -o.PricePerUnit);
                    foreach (var order in tracked.Skip(1))
                        order.HasBeenNotified = true;
                }
            }
            finally { gate.Release(); }
        }
    }

    internal async Task AddLoadedOrder(OrderEntry order)
    {
        // Closed rows have a write TTL. Per-row deletes here block matching for the entire restore.
        if (order.ClosedAt <= DateTime.UtcNow - ClosedRetention)
            return;
        order.Timestamp = DatabaseTime(order.Timestamp);
        order.IsExpired |= order.ClosedAt.HasValue || order.Timestamp <= DateTime.UtcNow.AddDays(-7);
        var gate = itemLocks.GetOrAdd(order.ItemId, _ => new(1));
        await gate.WaitAsync();
        try
        {
            if (removedDuringLoad.ContainsKey((order.ItemId, order.UserId, order.Timestamp))
                || ordersByItem.TryGetValue(order.ItemId, out var owned) && owned.ContainsKey(OrderId(order)))
                return; // A live observation/removal takes precedence over a startup database read.
            IndexOrder(order);
            var book = cache.GetOrAdd(order.ItemId, _ => new());
            var side = order.IsSell ? book.Sell : book.Buy;
            if (!order.IsExpired)
                ReplaceAnonymous(side, order);
            if (!order.IsExpired && order.Filled < order.Amount)
                side.Add(order);
        }
        finally { gate.Release(); }
    }

    private byte[] loadPagingState;
    private int loadedOrderCount;
    private int loadedPageCount;
    private bool loadPagingFinished;

    /// <summary>Fetches one page of the order_book table; the seam allows tests to fake pages.</summary>
    protected virtual async Task<(IEnumerable<OrderEntry> Rows, byte[] PagingState)> FetchOrderPageAsync(byte[] pagingState)
    {
        var query = orderBookTable.Select(order => order);
        query.SetPageSize(OrderBookLoadPageSize);
        query.SetAutoPage(false);
        query.SetConsistencyLevel(ConsistencyLevel.LocalOne);
        if (pagingState != null && pagingState.Length != 0)
            query.SetPagingState(pagingState);

        var page = await query.ExecutePagedAsync().ConfigureAwait(false);
        return (page.ToList(), page.PagingState);
    }

    /// <summary>Creates the table and runs migrations; the seam allows tests to skip the database.</summary>
    protected virtual async Task EnsureSchemaAsync()
    {
        await orderBookTable.CreateIfNotExistsAsync();
        await Migrations.AddHasBeenNotifiedMigration.EnsureColumns(sessionContainer.Session, logger);
    }

    protected virtual void InitOrderTable(MappingConfiguration mapping)
        => orderBookTable = new Table<OrderEntry>(sessionContainer.Session, mapping);

    protected virtual Task PageRetryDelay(int failures)
        => Task.Delay(TimeSpan.FromSeconds(Math.Min(failures, 10)));

    /// <summary>
    /// Pages through the table. Paging state and counters live in fields so a failed page
    /// (or a retry of the whole load) resumes after the last processed page instead of rescanning.
    /// </summary>
    private async Task LoadPersistedOrders(Action readChanges, CancellationToken token)
    {
        const int maxPageFailures = 20;
        var failures = 0;
        while (!loadPagingFinished)
        {
            token.ThrowIfCancellationRequested();
            (IEnumerable<OrderEntry> Rows, byte[] PagingState) page;
            try
            {
                page = await FetchOrderPageAsync(loadPagingState).ConfigureAwait(false);
            }
            catch (System.Exception e)
            {
                failures++;
                logger.LogWarning(e, "Loading order book page failed (failure {Failure}/{Max}); {Pages} pages / {Rows} rows loaded so far, resuming from that page",
                    failures, maxPageFailures, loadedPageCount, loadedOrderCount);
                if (failures >= maxPageFailures)
                    throw;
                await PageRetryDelay(failures).ConfigureAwait(false);
                continue;
            }
            failures = 0;
            foreach (var order in page.Rows)
            {
                await AddLoadedOrder(order);
                loadedOrderCount++;
            }
            readChanges();
            loadedPageCount++;
            loadPagingState = page.PagingState;
            loadPagingFinished = loadPagingState == null || loadPagingState.Length == 0;
        }
    }

    private sealed record Snapshot(string UserId, List<OrderEntry> Orders);

    // Controllers and matching cannot mutate this book until Load finishes. The serving pod
    // publishes complete per-user snapshots, including removals and retained closed orders.
    private async Task ReplaceRestoredOrders(string userId, List<OrderEntry> orders)
    {
        if (ordersByUser.TryRemove(userId, out var previous))
            foreach (var (id, order) in previous)
            {
                ordersByItem[order.ItemId].TryRemove(id, out _);
                var book = cache[order.ItemId];
                (order.IsSell ? book.Sell : book.Buy).Remove(order);
            }
        foreach (var order in orders)
            await AddLoadedOrder(order);
    }

    internal async Task Load(CancellationToken cancellationToken = default)
    {
        if (publisher == null)
            await Restore(null, null, cancellationToken);
        else
            await RestoreWithSubscription(cancellationToken);
        ordersLoaded = true;
        BazaarTelemetry.Ready.Set(1);
        removedDuringLoad.Clear();
        active.SetResult();
        logger.LogInformation("Bazaar matching ready after writer handoff");
    }

    // Rebuild every HUD and recover every confirmed fill through the existing deduplication
    // script after the old writer and our own subscription have both stopped.
    internal Task RecoverPublications(CancellationToken token) =>
        Parallel.ForEachAsync(AllUserOrders.DistinctBy(o => o.UserId),
            new ParallelOptions { MaxDegreeOfParallelism = LedgerConcurrency.MaxDegreeOfParallelism, CancellationToken = token },
            async (order, _) => await PublishOrders(order));

    private volatile bool handoffInterrupted;

    private async Task RestoreWithSubscription(CancellationToken cancellationToken)
    {
        // A lost subscription creates a gap in the handoff. Fail startup and let the next
        // process rebuild from Scylla while the previous replica continues serving.
        var redis = publisher.Connection;
        void Failed(object sender, ConnectionFailedEventArgs args) => handoffInterrupted = true;
        redis.ConnectionFailed += Failed;
        try
        {
            var subscriber = redis.GetSubscriber();
            var updates = await subscriber.SubscribeAsync(RedisChannel.Literal(BazaarOrderPublisher.Channel));
            try
            {
                if (!subscriber.IsConnected(RedisChannel.Literal(BazaarOrderPublisher.Channel)))
                    throw new InvalidOperationException("Bazaar handoff subscription unavailable");
                var previous = await redis.GetDatabase().StringGetAsync(BazaarOrderPublisher.Writer);
                await Restore(updates, previous, cancellationToken);
            }
            catch
            {
                await updates.UnsubscribeAsync();
                throw;
            }
            if (handoffInterrupted)
                throw new InvalidOperationException("Bazaar handoff subscription interrupted");
        }
        finally { redis.ConnectionFailed -= Failed; }
    }

    private async Task Restore(ChannelMessageQueue updates, string previous, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        BazaarTelemetry.Ready.Set(0);
        logger.LogInformation("Loading Bazaar order ledger; matching unavailable until restore completes");
        var mapping = new MappingConfiguration()
            .Define(new Map<OrderEntry>()
                .PartitionKey(o => o.ItemId)
                .ClusteringKey(o => o.Timestamp)
                .ClusteringKey(o => o.UserId)
                .TableName("order_book")
                .Column(o => o.Amount, cm => cm.WithName("amount"))
                .Column(o => o.IsSell, cm => cm.WithName("is_sell"))
                .Column(o => o.PlayerName, cm => cm.WithName("player_name").WithSecondaryIndex())
                .Column(o => o.PricePerUnit, cm => cm.WithName("price_per_unit"))
                .Column(o => o.Timestamp, cm => cm.WithName("timestamp"))
                .Column(o => o.UserId, cm => cm.WithName("user_id").WithSecondaryIndex())
                .Column(o => o.ItemId, cm => cm.WithName("item_id"))
                .Column(o => o.HasBeenNotified, cm => cm.WithName("has_been_notified"))
                .Column(o => o.Filled, cm => cm.WithName("filled"))
                .Column(o => o.IsEstimate, cm => cm.WithName("is_estimate"))
                .Column(o => o.IsExpired, cm => cm.WithName("is_expired"))
                .Column(o => o.Claimed, cm => cm.WithName("claimed"))
                .Column(o => o.ClosedAt, cm => cm.WithName("closed_at"))
                .Column(o => o.FilledAt, cm => cm.WithName("filled_at"))
                .Column(o => o.IsTopOrder, cm => cm.Ignore())
            );
        ArgumentNullException.ThrowIfNull(sessionContainer.Session);
        InitOrderTable(mapping);
        var changes = new Dictionary<string, List<OrderEntry>>();
        void ReadChanges()
        {
            while (updates != null && updates.TryRead(out var message))
            {
                var snapshot = JsonConvert.DeserializeObject<Snapshot>(message.Message);
                changes[snapshot.UserId] = snapshot.Orders;
            }
        }
        for (int i = 0; ; i++)
            try
            {
                await EnsureSchemaAsync();
                await LoadPersistedOrders(ReadChanges, cancellationToken).ConfigureAwait(false);
                break;
            }
            catch (System.Exception e) when (i < 99 && !cancellationToken.IsCancellationRequested)
            {
                // Cap delay at 60 s to avoid blocking for hours on repeated Cassandra timeouts
                var delayMs = Math.Min(10_000 * (i + 1), 60_000);
                logger.LogError(e, "loading order book (attempt {Attempt}/100, retrying in {Delay}s)", i + 1, delayMs / 1000);
                await Task.Delay(delayMs, cancellationToken);
            }

        await MarkOldOrdersAsNotified();
        ReadChanges();
        var synchronized = 0;
        async Task CatchUp()
        {
            while (changes.Count > 0)
            {
                foreach (var (user, orders) in changes)
                    await ReplaceRestoredOrders(user, orders);
                synchronized += changes.Count;
                changes.Clear();
                ReadChanges();
            }
        }
        await CatchUp();
        if (updates != null)
        {
            var redis = publisher.Connection;
            if (await redis.GetDatabase().StringGetAsync(BazaarOrderPublisher.Writer) != previous
                || handoffInterrupted || !redis.GetSubscriber().IsConnected(RedisChannel.Literal(BazaarOrderPublisher.Channel))
                || (synchronized > 0 && (previous == null || previous.StartsWith("done:"))))
                throw new InvalidOperationException("Bazaar writer or subscription changed during restore");
        }
        RestoredAt = DateTime.UtcNow;
        if (updates != null)
        {
            await publisher.TakeOwnership(previous, cancellationToken);
            // A ping on the subscription connection is a barrier for the old writer's final publications.
            await publisher.Connection.GetSubscriber().PingAsync();
            await updates.UnsubscribeAsync();
            ReadChanges();
            await CatchUp();
        }
        logger.LogInformation("Bazaar ledger restored: {OrderCount} entries for {ItemCount} items, {Changes} synchronized snapshots in {ElapsedMs} ms",
            loadedOrderCount, cache.Count, synchronized, Stopwatch.GetElapsedTime(started).TotalMilliseconds);
    }
}
