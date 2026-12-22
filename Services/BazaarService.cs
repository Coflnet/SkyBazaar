using System.Threading.Tasks;
using System;
using System.Linq;
using Microsoft.Extensions.Configuration;
using dev;
using System.Collections.Generic;
using Cassandra;
using Cassandra.Data.Linq;
using Coflnet.Sky.SkyBazaar.Models;
using Cassandra.Mapping;
using Newtonsoft.Json;
using Microsoft.Extensions.Logging;
using Coflnet.Sky.Core;
using System.Linq.Expressions;
using RestSharp;
using System.Collections.Concurrent;
using System.Threading;
using Coflnet.Sky.SkyBazaar.Services;

namespace Coflnet.Sky.SkyAuctionTracker.Services
{
    public interface ISessionContainer
    {
        /// <summary>
        /// The cassandra session
        /// </summary>
        ISession Session { get; }
    }
    public class BazaarService : ISessionContainer
    {
        private const string TABLE_NAME_DAILY_NEW = "QuickStatusDaly";
        private const string TABLE_NAME_DAILY = "QuickStatusDaly";
        private const string TABLE_NAME_HOURLY = "QuickStatusHourly";
        private const string TABLE_NAME_RECENT_HOURLY = "QuickStatusRecent3";
        private const string TABLE_NAME_MINUTES_LEGACY = "QuickStatusMin";
        private const string TABLE_NAME_MINUTES = "QuickStatusMin15Day";
        private const string TABLE_NAME_SECONDS = "QuickStatusSeconds";
        internal const int SECONDS_RETENTION_SECONDS = 60 * 60 * 24 * 21;
        private const int RECENT_HOURS_PAGE_SIZE = 512;
        private const string DEFAULT_ITEM_TAG = "STOCK_OF_STONKS";
        private static bool ranCreate;
        public DateTime LastSuccessfullDB { get; private set; }
        private IConfiguration config;
        private ILogger<BazaarService> logger;
        ISession _session;
        private readonly IBlobHistoryStore blobStore;
        private readonly int retentionHotDays;
        private volatile LegacyTableState legacyMinuteTable = LegacyTableState.Unknown;
        /// <summary>
        /// <inheritdoc/>
        /// </summary>
        public ISession Session => _session;

        /// <summary>
        /// Snapshot of distinct product ids currently tracked in live state. Used by the
        /// history archive service to enumerate items without a separate API call.
        /// </summary>
        public IReadOnlyList<string> GetKnownProductIds()
        {
            return currentState.Select(s => s.ProductId).Where(p => !string.IsNullOrEmpty(p)).Distinct().ToList();
        }

        private static Prometheus.Counter insertCount = Prometheus.Metrics.CreateCounter("sky_bazaar_status_insert", "How many inserts were made");
        private static Prometheus.Counter insertFailed = Prometheus.Metrics.CreateCounter("sky_bazaar_status_insert_failed", "How many inserts failed");
        private static Prometheus.Counter checkSuccess = Prometheus.Metrics.CreateCounter("sky_bazaar_check_success", "How elements where found in cassandra");
        private static Prometheus.Counter checkFail = Prometheus.Metrics.CreateCounter("sky_bazaar_check_fail", "How elements where not found in cassandra");
        private static Prometheus.Counter aggregateCount = Prometheus.Metrics.CreateCounter("sky_bazaar_aggregation", "How many aggregations were started (should be one every 5 min)");

        private List<StorageQuickStatus> currentState = new List<StorageQuickStatus>();
        private readonly LastKnownPrices lastKnownPrices = new LastKnownPrices();
        private SemaphoreSlim sessionOpenLock = new SemaphoreSlim(1);
        private SemaphoreSlim insertConcurrencyLock = new SemaphoreSlim(20);

        private static readonly Prometheus.Histogram checkSuccessHistogram = Prometheus.Metrics
            .CreateHistogram("sky_bazaar_check_success_histogram", "Histogram of successfuly checked elements",
                new Prometheus.HistogramConfiguration
                {
                    Buckets = Prometheus.Histogram.LinearBuckets(start: 1, width: 10_000_000, count: 40)
                }
            );

        private static readonly Prometheus.Histogram checkFailHistogram = Prometheus.Metrics
            .CreateHistogram("sky_bazaar_check_fail_histogram", "Histogram of failed checked elements",
                new Prometheus.HistogramConfiguration
                {
                    Buckets = Prometheus.Histogram.LinearBuckets(start: 1, width: 10_000_000, count: 40)
                }
            );

        public BazaarService(IConfiguration config, ILogger<BazaarService> logger, ISession session, IBlobHistoryStore blobStore = null)
        {
            this.config = config;
            this.logger = logger;
            _session = session;
            this.blobStore = blobStore;
            if (!int.TryParse(config["HISTORY_ARCHIVE:RETENTION_HOT_DAYS"], out retentionHotDays) || retentionHotDays <= 0)
                retentionHotDays = 30;
        }

        private enum LegacyTableState { Unknown, Present, Dropped }

        /// <summary>
        /// False once <c>QuickStatusMin</c> no longer exists. The database is asked once per process instead of the drop setting,
        /// because a requested drop can be refused and the setting can be removed after the drop. Unclear answers count as present.
        /// </summary>
        internal async Task<bool> HasLegacyMinuteTableAsync()
        {
            var known = legacyMinuteTable;
            if (known != LegacyTableState.Unknown)
                return known == LegacyTableState.Present;
            var (found, _) = await QueryLegacyTableAsync().ConfigureAwait(false);
            // a drop noticed while the query was in flight wins
            var previous = Interlocked.CompareExchange(ref legacyMinuteTable, found, LegacyTableState.Unknown);
            return (previous == LegacyTableState.Unknown ? found : previous) != LegacyTableState.Dropped;
        }

        /// <summary>Id of the legacy table (a recreated table gets another one); null if it is gone or can not be read.</summary>
        internal async Task<Guid?> GetLegacyTableIdAsync() => (await QueryLegacyTableAsync().ConfigureAwait(false)).Id;

        /// <summary>
        /// Every read of the legacy table outside the audit. Null once the table is gone, also when another process dropped it after
        /// this one had seen it: an error makes the reader ask the schema again before it gives up. The rows have to be
        /// materialised inside <paramref name="read"/>.
        /// </summary>
        private async Task<T> ReadLegacyAsync<T>(Func<Task<T>> read) where T : class
        {
            if (!await HasLegacyMinuteTableAsync().ConfigureAwait(false))
                return null;
            try
            {
                return await read().ConfigureAwait(false);
            }
            catch (DriverException)
            {
                var (state, _) = await QueryLegacyTableAsync().ConfigureAwait(false);
                if (state != LegacyTableState.Dropped)
                    throw;
                legacyMinuteTable = LegacyTableState.Dropped;
                return null;
            }
        }

        private async Task<(LegacyTableState State, Guid? Id)> QueryLegacyTableAsync()
        {
            try
            {
                var legacy = TABLE_NAME_MINUTES_LEGACY.ToLowerInvariant();
                var current = TABLE_NAME_MINUTES.ToLowerInvariant();
                var rows = await _session.ExecuteAsync(new SimpleStatement(
                    "SELECT table_name, id FROM system_schema.tables WHERE keyspace_name = ? AND table_name IN (?, ?)", _session.Keyspace, legacy, current)).ConfigureAwait(false);
                var ids = rows.ToDictionary(r => r.GetValue<string>("table_name"), r => r.GetValue<Guid>("id"));
                if (ids.TryGetValue(legacy, out var id))
                    return (LegacyTableState.Present, id);
                // without the current table in the answer the keyspace is wrong or not set up yet, which proves nothing
                return (ids.ContainsKey(current) ? LegacyTableState.Dropped : LegacyTableState.Unknown, null);
            }
            catch (Exception e)
            {
                logger?.LogWarning(e, "Could not check whether {Table} exists; treating it as present", TABLE_NAME_MINUTES_LEGACY);
                return (LegacyTableState.Unknown, null);
            }
        }

        /// <summary>Drops the legacy table; readers here and in other processes notice it on their own (<see cref="ReadLegacyAsync"/>).</summary>
        internal async Task DropLegacyMinuteTableAsync()
        {
            // the automatic snapshot of a big table can outlast the default client timeout
            var drop = new SimpleStatement("DROP TABLE IF EXISTS " + TABLE_NAME_MINUTES_LEGACY).SetReadTimeoutMillis(5 * 60 * 1000);
            await _session.ExecuteAsync(drop).ConfigureAwait(false);
            legacyMinuteTable = LegacyTableState.Dropped;
        }

        internal async Task NewPull(int i, BazaarPull bazaar)
        {
            await AddEntry(bazaar);
        }


        private static void RemoveRedundandInformation(int i, BazaarPull pull, List<BazaarPull> lastMinPulls)
        {
            var lastPull = lastMinPulls.First();
            var lastPullDic = lastPull
                    .Products.ToDictionary(p => p.ProductId);

            var sellChange = 0;
            var buyChange = 0;
            var productCount = pull.Products.Count;

            var toRemove = new List<ProductInfo>();

            for (int index = 0; index < productCount; index++)
            {
                var currentProduct = pull.Products[index];
                var currentStatus = currentProduct.QuickStatus;
                var lastProduct = lastMinPulls.SelectMany(p => p.Products)
                                .Where(p => p.ProductId == currentStatus.ProductId)
                                .OrderByDescending(p => p.Id)
                                .FirstOrDefault();

                var lastStatus = new QuickStatus();
                if (lastProduct != null)
                {
                    lastStatus = lastProduct.QuickStatus;
                }
                // = lastPullDic[currentStatus.ProductId].QuickStatus;

                var takeFactor = i % 60 == 0 ? 30 : 3;

                if (currentStatus.BuyOrders == lastStatus.BuyOrders)
                {
                    // nothing changed
                    currentProduct.BuySummery = null;
                    buyChange++;
                }
                else
                {
                    currentProduct.BuySummery = currentProduct.BuySummery.Take(takeFactor).ToList();
                }
                if (currentStatus.SellOrders == lastStatus.SellOrders)
                {
                    // nothing changed
                    currentProduct.SellSummary = null;
                    sellChange++;
                }
                else
                {
                    currentProduct.SellSummary = currentProduct.SellSummary.Take(takeFactor).ToList();
                }
                if (currentProduct.BuySummery == null && currentProduct.SellSummary == null)
                {
                    toRemove.Add(currentProduct);
                }
            }
            //Console.WriteLine($"Not saving {toRemove.Count}");

            foreach (var item in toRemove)
            {
                pull.Products.Remove(item);
            }

            Console.WriteLine($"  BuyChange: {productCount - buyChange}  SellChange: {productCount - sellChange}");
            //context.Update(lastPull);
        }

        internal async Task<IEnumerable<ItemPrice>> GetCurrentPrices(List<string> tags)
        {
            var now = DateTime.UtcNow;
            return currentState.Select(s => new ItemPrice
            {
                ProductId = s.ProductId,
                BuyPrice = lastKnownPrices.BuyPrice(s.ProductId, s.BuyPrice, now),
                DailyBuyVolume = (int)(s.BuyMovingWeek / 7),
                DailySellVolume = (int)(s.SellMovingWeek / 7),
                SellPrice = lastKnownPrices.SellPrice(s.ProductId, s.SellPrice, now)
            });
        }

        internal List<ItemPrice> GetLivePrices() => LivePrices(currentState, DateTime.UtcNow);

        internal static List<ItemPrice> LivePrices(IReadOnlyCollection<StorageQuickStatus> snapshot, DateTime now)
        {
            if (snapshot.Count == 0)
                return [];
            var latest = snapshot.Max(s => s.TimeStamp);
            if (now - latest > TimeSpan.FromMinutes(2))
                return [];
            return snapshot.Where(s => s.TimeStamp == latest).Select(s => new ItemPrice
            {
                ProductId = s.ProductId,
                // Hypixel's buy summary is the book the player buys from (sell orders).
                BuyPrice = s.BuyOrders?.Where(o => o.Amount > 0 && o.PricePerUnit > 0).MinBy(o => o.PricePerUnit)?.PricePerUnit ?? 0,
                SellPrice = s.SellOrders?.Where(o => o.Amount > 0 && o.PricePerUnit > 0).MaxBy(o => o.PricePerUnit)?.PricePerUnit ?? 0,
                DailyBuyVolume = (int)(s.BuyMovingWeek / 7),
                DailySellVolume = (int)(s.SellMovingWeek / 7)
            }).ToList();
        }


        internal async Task CheckAggregation(ISession session, IEnumerable<BazaarPull> bazaar)
        {
            var timestamp = bazaar.Last().Timestamp;
            var boundary = TimeSpan.FromMinutes(5);
            if (bazaar.All(b => IsTimestampWithinGroup(b.Timestamp, boundary)))
                return; // nothing to do
            Console.WriteLine("aggregating minutes " + timestamp);
            _ = Task.Run(async () =>
            {
                try
                {
                    await RunAgreggation(session, timestamp);
                }
                catch (System.Exception e)
                {
                    logger.LogError(e, "aggregation");
                }
            });
        }

        private async Task RunAgreggation(ISession session, DateTime timestamp)
        {
            aggregateCount.Inc();
            var ids = await GetAllItemIds();
            foreach (var itemId in ids)
            {
                try
                {
                    await AggregateMinutes(session, timestamp - TimeSpan.FromMinutes(30), TimeSpan.FromMinutes(10), itemId, timestamp + TimeSpan.FromSeconds(1));
                }
                catch (Exception e)
                {
                    if (e.Message.Contains("Unrecognized name quaterid"))
                        await Task.Delay(10_000);
                    logger.LogError(e, "aggregation failed for minutes");
                }
            }
            logger.LogInformation("aggregated minutes with timestamp " + timestamp);
            if (IsTimestampWithinGroup(timestamp, TimeSpan.FromHours(2)))
                return;
            Console.WriteLine("aggregating hours");
            foreach (var itemId in ids)
            {
                try
                {
                    await AggregateHours(session, timestamp - TimeSpan.FromHours(6), itemId);
                }
                catch (Exception e)
                {
                    logger.LogError(e, "aggregation failed for hours");
                }
            }

            if (!ShouldAggregateDays(timestamp))
                return;
            foreach (var itemId in ids)
            {
                await AggregateDays(session, LiveDayAggregationStart(DateTime.UtcNow), itemId);
            }
        }

        private static bool IsTimestampWithinGroup(DateTime timestamp, TimeSpan boundary)
        {
            return timestamp.Subtract(TimeSpan.FromSeconds(20)).RoundDown(boundary) == timestamp.RoundDown(boundary);
        }

        public async Task Aggregate(ISession session)
        {
            var minutes = GetMinutesTable(session);

            // minute loop
            var startDate = new DateTime(2025, 1, 17);
            var length = TimeSpan.FromHours(6);
            // stonks have always been on bazaar
            string[] ids = await GetAllItemIds();
            var list = new ConcurrentQueue<string>();
            foreach (var item in ids)
            {
                var itemId = item;
                var minTime = new DateTime(2025, 1, 24);
                var maxTime = new DateTime(2025, 1, 26);
                var count = await GetDaysTable(session).Where(r => r.TimeStamp > minTime && r.TimeStamp < maxTime && r.ProductId == itemId).Count().ExecuteAsync();
                if (count != 0)
                {
                    Console.WriteLine("Item already aggregated " + itemId);
                    continue;
                }
                list.Enqueue(item);
            }
            await Task.Delay(60000);
            var workers = new List<Task>();
            for (int i = 0; i < 1; i++)
            {
                var worker = Task.Run(async () =>
                {
                    while (list.TryDequeue(out string itemId))
                    {
                        try
                        {
                            await NewMethod(session, startDate, length, itemId);
                        }
                        catch (Exception e)
                        {
                            logger.LogError(e, "aggregation failed");
                        }
                    }
                    Console.WriteLine("Done aggregating, yay ");

                });
                workers.Add(worker);
            }

            await Task.WhenAll(workers);
        }

        private async Task NewMethod(ISession session, DateTime startDate, TimeSpan length, string itemId)
        {
            Console.WriteLine("doing: " + itemId);
            await AggregateMinutes(session, startDate, length, itemId, DateTime.UtcNow);
            // hour loop
            await AggregateHours(session, startDate, itemId);
            // day loop
            await AggregateDays(session, startDate, itemId);

            await Task.Delay(10000);
        }

        /// <summary>
        /// First day the live daily run looks at: UTC midnight two days back. The run happens right after 02:00 UTC (see
        /// <see cref="ShouldAggregateDays"/>), so the window [D-2, D) covers D-2 (already present, skipped by its count) and D-1,
        /// whose last 2-hour block [22:00, 24:00) is aggregated earlier in that same run.
        /// </summary>
        internal static DateTime LiveDayAggregationStart(DateTime now) => (now - TimeSpan.FromDays(2)).RoundDown(TimeSpan.FromDays(1));

        /// <summary>
        /// True for the first run after the 02:00 UTC boundary (same 20 s crossing logic as <see cref="IsTimestampWithinGroup"/>).
        /// The last 2-hour block of a day only exists once the 02:00 hour run has aggregated it.
        /// </summary>
        internal static bool ShouldAggregateDays(DateTime timestamp)
            => !IsTimestampWithinGroup(timestamp - TimeSpan.FromHours(2), TimeSpan.FromDays(1));

        private static async Task AggregateDays(ISession session, DateTime startDate, string itemId)
        {
            startDate = startDate.RoundDown(TimeSpan.FromDays(1));
            await AggregateDaysData(session, startDate, TimeSpan.FromDays(2), itemId, GetNewDaysTable(session), async (a, b, c, d) =>
            {
                var block = await CreateBlockAggregated(a, b, c, d, GetSplitHoursTable(a));
                if (block == null)
                    return null;
                // canonical daily timestamp: day start 00:00 UTC, same as the rebuild job
                block.TimeStamp = c.RoundDown(TimeSpan.FromDays(1));
                return block;
            }, TimeSpan.FromDays(1));

        }

        private static async Task AggregateDaysData(ISession session, DateTime startDate, TimeSpan length, string itemId, Table<AggregatedQuickStatus> minTable,
            Func<ISession, string, DateTime, DateTime, Task<AggregatedQuickStatus>> Aggregator, TimeSpan detailedLength, int minCount = 29, DateTime stopTime = default)
        {
            if (stopTime == default)
                stopTime = DateTime.UtcNow;
            for (var start = startDate; start + length < stopTime; start += length)
            {
                var end = start + length;
                Expression<Func<AggregatedQuickStatus, bool>> currentSelect = DaySelectExpression(itemId, start - detailedLength, end);
                // check the bigger table for existing records
                await AggregateAfterCheck<AggregatedQuickStatus>(session, length, itemId, minTable, Aggregator, detailedLength, minCount, start, end, currentSelect);
            }
        }

        internal async Task AggregateHours(ISession session, DateTime startDate, string itemId)
        {
            await AggregateMinutesData(session, startDate, TimeSpan.FromHours(4), itemId, GetSplitHoursTable(session), async (a, b, c, d) =>
            {
                var block = await CreateBlockAggregated(a, b, c, d, GetSplitMinutesTable(a));
                try
                {
                    if(block == null)
                        return null;
                    var blockCopy = new SplitAggregatedQuickStatus(block);
                    // round timestamp to make the compaction collide if multiple are inserted
                    block.TimeStamp = block.TimeStamp.RoundDown(TimeSpan.FromHours(2));
                    await RecentHoursTable(session).Insert(block).ExecuteAsync();
                }
                catch (Exception e)
                {
                    Console.WriteLine("Failed to insert recent hours " + e);
                }
                return block;
            }, TimeSpan.FromHours(2));
        }

        private static async Task AggregateMinutes(ISession session, DateTime startDate, TimeSpan length, string itemId, DateTime endDate)
        {
            if (endDate == default)
                endDate = DateTime.UtcNow;
            var minuteTable = GetSplitMinutesTable(session);
            for (var start = startDate; start + length < endDate; start += length)
            {
                var end = start + length;
                var existing = await LoadMinuteAggregateRange(minuteTable, itemId, start - TimeSpan.FromMinutes(5), end).ConfigureAwait(false);
                var lookup = existing.GroupBy(e => e.TimeStamp.RoundDown(TimeSpan.FromMinutes(5))).Select(e => e.First()).ToDictionary(e => e.TimeStamp.RoundDown(TimeSpan.FromMinutes(5)));
                var addCount = 0;
                var skipped = 0;
                var lineMinCount = start < new DateTime(2022, 1, 1) ? 1 : 29;
                for (var detailedStart = start; detailedStart < end; detailedStart += TimeSpan.FromMinutes(5))
                {
                    if (lookup.TryGetValue(detailedStart.RoundDown(TimeSpan.FromMinutes(5)), out FifteenDayAggregatedQuickStatus sum) && sum.Count >= lineMinCount)
                    {
                        skipped++;
                        continue;
                    }

                    var detailedEnd = detailedStart + TimeSpan.FromMinutes(5);
                    var result = await CreateBlock(session, itemId, detailedStart, detailedEnd).ConfigureAwait(false);
                    if (result == null)
                        continue;
                    await session.ExecuteAsync(minuteTable.Insert(result)).ConfigureAwait(false);
                    addCount += result.Count;
                }
                LogChecked(length, start, minuteTable.Name, itemId, addCount, skipped);
            }
        }

        private static async Task<string[]> GetAllItemIds()
        {
            var client = new RestClient("https://sky.coflnet.com");
            var stringRes = await client.ExecuteAsync(new RestRequest("/api/items/bazaar/tags"));
            var ids = JsonConvert.DeserializeObject<string[]>(stringRes.Content);
            return ids;
        }

        private static async Task AggregateMinutesData(ISession session, DateTime startDate, TimeSpan length, string itemId, Table<SplitAggregatedQuickStatus> minTable,
            Func<ISession, string, DateTime, DateTime, Task<SplitAggregatedQuickStatus>> Aggregator, TimeSpan detailedLength, int minCount = 29, DateTime stopTime = default)
        {
            if (stopTime == default)
                stopTime = DateTime.UtcNow;
            for (var start = startDate; start + length < stopTime; start += length)
            {
                var end = start + length;
                Expression<Func<SplitAggregatedQuickStatus, bool>> currentSelect = SelectExpression(itemId, start - detailedLength, end);
                // check the bigger table for existing records
                await AggregateAfterCheck(session, length, itemId, minTable, Aggregator, detailedLength, minCount, start, end, currentSelect);
            }
        }

        private static async Task AggregateAfterCheck<T>(ISession session, TimeSpan length, string itemId, Table<T> minTable,
            Func<ISession, string, DateTime, DateTime, Task<T>> Aggregator, TimeSpan detailedLength, int minCount, DateTime start, DateTime end, Expression<Func<T, bool>> currentSelect)
             where T : AggregatedQuickStatus
        {
            var existing = await minTable.Where(currentSelect).ExecuteAsync();
            var lookup = existing.GroupBy(e => e.TimeStamp.RoundDown(detailedLength)).Select(e => e.First()).ToDictionary(e => e.TimeStamp.RoundDown(detailedLength));
            var addCount = 0;
            var skipped = 0;
            var lineMinCount = start < new DateTime(2022, 1, 1) ? 1 : minCount;
            for (var detailedStart = start; detailedStart < end; detailedStart += detailedLength)
            {
                if (lookup.TryGetValue(detailedStart.RoundDown(detailedLength), out T sum) && sum.Count >= lineMinCount)
                {
                    skipped++;
                    continue;
                }

                var detailedEnd = detailedStart + detailedLength;
                T result = await Aggregator(session, itemId, detailedStart, detailedEnd);
                if (result == null)
                    continue;
                await session.ExecuteAsync(minTable.Insert(result));
                addCount += result.Count;
            }
            LogChecked(length, start, minTable.Name, itemId, addCount, skipped);
        }

        /// <summary>
        /// The live minute aggregation checks every product in 10 minute windows every five minutes,
        /// printing each of them drowned out everything else in the container log.
        /// Only windows of an hour or more (hour/day aggregation, backfill) get a line.
        /// </summary>
        internal static bool ShouldLogChecked(TimeSpan length)
        {
            return length >= TimeSpan.FromHours(1);
        }

        private static void LogChecked(TimeSpan length, DateTime start, string tableName, string itemId, int addCount, int skipped)
        {
            if (!ShouldLogChecked(length))
                return;
            Console.WriteLine($"checked {start} {tableName} {itemId} {addCount}\t{skipped}");
        }

        private static async Task<FifteenDayAggregatedQuickStatus> CreateBlock(ISession session, string itemId, DateTime detailedStart, DateTime detailedEnd)
        {
            var block = (await GetSmalestTable(session).Where(a => a.ProductId == itemId && a.TimeStamp >= detailedStart && a.TimeStamp < detailedEnd).ExecuteAsync())
                        .ToList().Select(qs =>
                        {
                            qs.BuyPrice = qs.BuyOrders?.FirstOrDefault()?.PricePerUnit ?? qs.BuyPrice;
                            qs.SellPrice = qs.SellOrders?.FirstOrDefault()?.PricePerUnit ?? qs.SellPrice;
                            return qs;
                        });
            if (block.Count() == 0)
                return null; // no data for this 
            var result = new AggregatedQuickStatus(block.First());
            // a price of 0 means "no orders on that side", never let it become the minimum
            result.MaxBuy = (float)HistoryAggregation.MaxPositive(block.Select(b => b.BuyPrice));
            result.MaxSell = (float)HistoryAggregation.MaxPositive(block.Select(b => b.SellPrice));
            result.MinBuy = (float)HistoryAggregation.MinPositive(block.Select(b => b.BuyPrice));
            result.MinSell = (float)HistoryAggregation.MinPositive(block.Select(b => b.SellPrice));
            result.Count = (short)block.Count();
            return new FifteenDayAggregatedQuickStatus(result);
        }
        private static async Task<SplitAggregatedQuickStatus> CreateBlockAggregated(ISession session, string itemId, DateTime detailedStart, DateTime detailedEnd, Table<SplitAggregatedQuickStatus> startingTable)
        {
            var quarter = SplitAggregatedQuickStatus.GetQuarterId(detailedEnd - TimeSpan.FromSeconds(1));
            var block = (await startingTable.Where(a => a.ProductId == itemId && a.TimeStamp >= detailedStart && a.TimeStamp < detailedEnd && a.QuaterId == quarter).ExecuteAsync()).ToList();
            if (block.Count() == 0)
                return null; // no data for this 
            var children = block.Cast<AggregatedQuickStatus>().ToList();
            return new(HistoryAggregation.Aggregate(children, children[0].TimeStamp));
        }

        private async Task<SplitAggregatedQuickStatus> CreateBlockAggregated(ISession session, string itemId, DateTime detailedStart, DateTime detailedEnd, Table<FifteenDayAggregatedQuickStatus> startingTable)
        {
            var block = await LoadMinuteAggregateRange(startingTable, itemId, detailedStart, detailedEnd).ConfigureAwait(false);
            if (block.Count == 0)
                return await ReadLegacyAsync(() => CreateBlockAggregated(session, itemId, detailedStart, detailedEnd, GetLegacySplitMinutesTable(session))).ConfigureAwait(false);
            var children = block.Cast<AggregatedQuickStatus>().ToList();
            return new SplitAggregatedQuickStatus(HistoryAggregation.Aggregate(children, children[0].TimeStamp));
        }

        private static IEnumerable<int> GetFifteenDayBucketIdsDescending(DateTime start, DateTime end)
        {
            var bucketStart = FifteenDayAggregatedQuickStatus.GetBucketId(start);
            var bucketEnd = FifteenDayAggregatedQuickStatus.GetBucketId(end.AddTicks(-1));
            for (var bucket = bucketEnd; bucket >= bucketStart; bucket--)
                yield return bucket;
        }

        private static IEnumerable<short> GetQuarterIdsDescending(DateTime start, DateTime end)
        {
            var quarterStart = SplitAggregatedQuickStatus.GetQuarterId(start);
            var quarterEnd = SplitAggregatedQuickStatus.GetQuarterId(end.AddTicks(-1));
            for (var quarter = quarterEnd; quarter >= quarterStart; quarter--)
                yield return (short)quarter;
        }

        private static async Task<List<FifteenDayAggregatedQuickStatus>> LoadMinuteAggregateRange(Table<FifteenDayAggregatedQuickStatus> minuteTable, string itemId, DateTime start, DateTime end)
        {
            var results = new List<FifteenDayAggregatedQuickStatus>();
            foreach (var bucketId in GetFifteenDayBucketIdsDescending(start, end))
            {
                var bucketRows = await minuteTable.Where(a => a.ProductId == itemId && a.TimeStamp >= start && a.TimeStamp < end && a.BucketId == bucketId)
                    .ExecuteAsync().ConfigureAwait(false);
                results.AddRange(bucketRows);
            }
            return results;
        }

        internal static void MergeHistoryResults<T>(List<AggregatedQuickStatus> target, IEnumerable<T> source, int count)
            where T : AggregatedQuickStatus
        {
            // Dedupe on whole seconds, not exact timestamps: v1 cold-tier blobs truncated timestamps to
            // seconds while hot rows have ms precision, so the same 5-minute row would otherwise appear
            // twice in the hot/cold overlap. Sources are merged hot first, so the existing row wins.
            var seen = target.Select(s => s.TimeStamp.Ticks / TimeSpan.TicksPerSecond).ToHashSet();
            foreach (var row in source.OrderByDescending(s => s.TimeStamp))
            {
                if (!seen.Add(row.TimeStamp.Ticks / TimeSpan.TicksPerSecond))
                    continue;
                target.Add(row);
                if (target.Count >= count)
                    break;
            }
            target.Sort((left, right) => right.TimeStamp.CompareTo(left.TimeStamp));
            if (target.Count > count)
                target.RemoveRange(count, target.Count - count);
        }

        private static IEnumerable<int> GetThirtyDayArchiveBucketIdsDescending(DateTime start, DateTime end)
        {
            if (end <= start)
                yield break;
            var bucketStart = ArchivedMinuteBlock.GetBucketId(start);
            // Use end (not end-1tick) so that when `end` is exactly aligned to a 30-day
            // bucket boundary, we still iterate the bucket that owns the boundary row
            // (a row exactly at `end` matches the `<= end` read filter and lives in the
            // higher-numbered bucket per the archive convention `>= bucketStart && < bucketEnd`).
            var bucketEnd = ArchivedMinuteBlock.GetBucketId(end);
            for (var bucket = bucketEnd; bucket >= bucketStart; bucket--)
                yield return bucket;
        }

        private static Cql CreateReadCql(string query, ConsistencyLevel? consistency, params object[] values)
        {
            var cql = new Cql(query, values);
            if (consistency.HasValue)
                cql.WithOptions(options => options.SetConsistencyLevel(consistency.Value));
            return cql;
        }

        /// <summary>Hot 5-minute rows of one 30-day archive bucket: both 15-day partitions of QuickStatusMin15Day, ascending.</summary>
        internal async Task<List<AggregatedQuickStatus>> LoadHotMinuteRowsAsync(string productId, int bucketId, DateTime start, DateTime end)
        {
            var table = GetSplitMinutesTable(_session);
            var (first, second) = ArchivedMinuteBlock.FifteenDayBucketIds(bucketId);
            var collected = new List<AggregatedQuickStatus>();
            foreach (var partition in new[] { first, second })
            {
                var rows = await table
                    .Where(r => r.ProductId == productId && r.BucketId == partition && r.TimeStamp >= start && r.TimeStamp < end)
                    .ExecuteAsync().ConfigureAwait(false);
                collected.AddRange(rows);
            }
            collected.Sort((a, b) => a.TimeStamp.CompareTo(b.TimeStamp));
            return collected;
        }

        /// <summary>Legacy 5-minute rows of [start, end); empty without querying once the legacy table is dropped.</summary>
        internal async Task<List<AggregatedQuickStatus>> LoadLegacyMinuteRowsAsync(string productId, DateTime start, DateTime end)
        {
            var collected = new List<AggregatedQuickStatus>();
            var table = GetLegacySplitMinutesTable(_session);
            foreach (var quarter in GetQuarterIdsDescending(start, end).Reverse())
            {
                var rows = await ReadLegacyAsync(async () => (await table
                    .Where(r => r.ProductId == productId && r.QuaterId == quarter && r.TimeStamp >= start && r.TimeStamp < end)
                    .ExecuteAsync().ConfigureAwait(false)).ToList()).ConfigureAwait(false);
                if (rows == null)
                    break;
                collected.AddRange(rows);
            }
            collected.Sort((a, b) => a.TimeStamp.CompareTo(b.TimeStamp));
            return collected;
        }

        /// <summary>
        /// Partition keys of the legacy table in one slice of the token ring. Raw CQL because LINQ has no BYPASS CACHE, which keeps
        /// the full scan from evicting the row cache of the live tables.
        /// </summary>
        internal async Task<List<(string ProductId, short QuarterId)>> ListLegacyPartitionsAsync(LegacyTokenRange range, ConsistencyLevel consistency, CancellationToken ct)
        {
            var result = new List<(string, short)>();
            byte[] pagingState = null;
            do
            {
                ct.ThrowIfCancellationRequested();
                var statement = new SimpleStatement(range.PartitionQuery(TABLE_NAME_MINUTES_LEGACY), range.Start, range.End)
                    .SetConsistencyLevel(consistency).SetPageSize(DEPTH_EXPORT_PAGE_SIZE).SetAutoPage(false);
                if (pagingState != null)
                    statement.SetPagingState(pagingState);
                var page = await _session.ExecuteAsync(statement).ConfigureAwait(false);
                result.AddRange(page.Select(r => (r.GetValue<string>("productid"), r.GetValue<short>("quaterid"))));
                pagingState = page.PagingState;
            }
            while (pagingState != null && pagingState.Length != 0);
            return result;
        }

        /// <summary>Every row of one legacy partition in time order, whatever its timestamp says (raw CQL for BYPASS CACHE, see <see cref="ListLegacyPartitionsAsync"/>).</summary>
        internal IAsyncEnumerable<AggregatedQuickStatus> StreamLegacyPartitionAsync(string productId, short quarterId, ConsistencyLevel consistency, CancellationToken ct)
            => FetchPaged<SplitAggregatedQuickStatus>(new Mapper(_session), "SELECT * FROM " + TABLE_NAME_MINUTES_LEGACY + " where ProductId = ? and QuaterId = ? BYPASS CACHE",
                consistency, read => read(), ct, productId, quarterId);

        private async Task<List<AggregatedQuickStatus>> LoadMinuteHistory(ISession session, string productId, DateTime start, DateTime end, int count, ConsistencyLevel? consistency = null)
        {
            var mapper = new Mapper(session);
            var results = new List<AggregatedQuickStatus>();
            foreach (var bucketId in GetFifteenDayBucketIdsDescending(start, end))
            {
                if (results.Count >= count)
                    break;
                var remaining = count - results.Count;
                var loaded = await mapper.FetchAsync<FifteenDayAggregatedQuickStatus>(CreateReadCql("SELECT * FROM " + TABLE_NAME_MINUTES
                    + " where ProductId = ? and TimeStamp > ? and TimeStamp <= ? and BucketId = ? Order by Timestamp DESC LIMIT " + remaining,
                    consistency, productId, start, end, bucketId)).ConfigureAwait(false);
                MergeHistoryResults(results, loaded, count);
            }

            var coldRows = new List<AggregatedQuickStatus>();
            // Cold tier (S3) for time ranges that fall outside the hot-tier retention window.
            if (blobStore != null && blobStore.IsEnabled)
            {
                var coldCutoff = DateTime.UtcNow.AddDays(-retentionHotDays);
                if (start < coldCutoff)
                {
                    var coldEnd = end < coldCutoff ? end : coldCutoff;
                    foreach (var bucketId in GetThirtyDayArchiveBucketIdsDescending(start, coldEnd))
                    {
                        if (results.Count >= count)
                            break;
                        try
                        {
                            var block = await blobStore.ReadBlobAsync(productId, bucketId).ConfigureAwait(false);
                            if (block == null)
                                continue;
                            var rows = block.ToRows().ToList();
                            bool InRange(AggregatedQuickStatus r) => r.TimeStamp > start && r.TimeStamp <= end;
                            // the best row of a window is chosen before the range is applied, so a range edge never changes the choice
                            MergeHistoryResults(results, HistoryArchiveService.MergePerWindow(rows, null).Where(InRange), count);
                            coldRows.AddRange(rows.Where(InRange));
                        }
                        catch (Exception ex)
                        {
                            logger?.LogWarning(ex, "Cold-tier read failed for {Product} bucket {Bucket}; falling back to legacy table.", productId, bucketId);
                        }
                    }
                }
            }

            // blobs hold every row, also several of one 5-minute window: these only fill up what the limit leaves free
            if (results.Count < count)
                MergeHistoryResults(results, coldRows, count);

            foreach (var quarterId in GetQuarterIdsDescending(start, end))
            {
                if (results.Count >= count)
                    break;
                var remaining = count - results.Count;
                var loaded = await ReadLegacyAsync(async () => (await mapper.FetchAsync<SplitAggregatedQuickStatus>(CreateReadCql("SELECT * FROM " + TABLE_NAME_MINUTES_LEGACY
                    + " where ProductId = ? and TimeStamp > ? and TimeStamp <= ? and QuaterId = ? Order by Timestamp DESC LIMIT " + remaining,
                    consistency, productId, start, end, quarterId)).ConfigureAwait(false)).ToList()).ConfigureAwait(false);
                if (loaded == null)
                    break; // the legacy table no longer exists
                MergeHistoryResults(results, loaded, count);
            }

            return results;
        }

        private static Expression<Func<SplitAggregatedQuickStatus, bool>> SelectExpression(string itemId, DateTime start, DateTime end)
        {
            var quarter = SplitAggregatedQuickStatus.GetQuarterId(end);
            return a => a.ProductId == itemId && a.TimeStamp >= start && a.TimeStamp < end && quarter == a.QuaterId;
        }
        private static Expression<Func<AggregatedQuickStatus, bool>> DaySelectExpression(string itemId, DateTime start, DateTime end)
        {
            return a => a.ProductId == itemId && a.TimeStamp >= start && a.TimeStamp < end;
        }

        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public async Task Create(ISession session = null)
        {
            if (ranCreate)
                return;
            ranCreate = true;

            session ??= await GetSession();

            // await session.ExecuteAsync(new SimpleStatement("DROP table Flip;"));
            Table<StorageQuickStatus> tenseconds = GetSplitSmalestTable(session);
            await tenseconds.CreateIfNotExistsAsync();

            var minutes = GetSplitMinutesTable(session);
            await minutes.CreateIfNotExistsAsync();
            var hours = GetSplitHoursTable(session);
            await hours.CreateIfNotExistsAsync();
            var daily = GetNewDaysTable(session);
            await daily.CreateIfNotExistsAsync();
            var recentHours = RecentHoursTable(session);
            await recentHours.CreateIfNotExistsAsync();

            try
            {
                // Query current compaction strategy for recent hours and seconds tables
                var compactionResult = await session.ExecuteAsync(new SimpleStatement($"SELECT table_name, compaction, default_time_to_live FROM system_schema.tables WHERE keyspace_name = '{session.Keyspace}' AND table_name IN ('{TABLE_NAME_RECENT_HOURLY.ToLower()}', '{TABLE_NAME_SECONDS.ToLower()}');"));
                var rows = compactionResult.ToDictionary(row => row.GetValue<string>("table_name"));
                var keeptime = 1209600 / 2;
                bool HasExpectedSettings(string tableName, int ttl, string windowSize)
                {
                    if (!rows.TryGetValue(tableName.ToLower(), out var row))
                        return false;
                    var compaction = row.GetValue<IDictionary<string, string>>("compaction");
                    var currentTtl = row.GetValue<int?>("default_time_to_live");
                    return compaction != null
                        && compaction.TryGetValue("class", out var compactionClass)
                        && compactionClass.Contains("TimeWindowCompactionStrategy")
                        && compaction.TryGetValue("compaction_window_size", out var currentWindowSize)
                        && currentWindowSize == windowSize
                        && currentTtl == ttl;
                }
                var needsUpdate = !HasExpectedSettings(TABLE_NAME_RECENT_HOURLY, keeptime, "1")
                    || !HasExpectedSettings(TABLE_NAME_SECONDS, SECONDS_RETENTION_SECONDS, "2");
                if (needsUpdate)
                {
                    await session.ExecuteAsync(new SimpleStatement(
                        $"ALTER TABLE {TABLE_NAME_RECENT_HOURLY} WITH compaction = {{'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'}} AND default_time_to_live = {keeptime};"));
                    await session.ExecuteAsync(new SimpleStatement(
                        $"ALTER TABLE {TABLE_NAME_SECONDS} WITH compaction = {{'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '2', 'compaction_window_unit': 'DAYS'}} AND default_time_to_live = {SECONDS_RETENTION_SECONDS};"));
                    logger.LogInformation("Set compaction strategy and retention for recent hours and seconds tables");
                }
                else
                {
                    logger.LogInformation("Recent hours and seconds tables already have the correct compaction strategy and TTL.");
                }
            }
            catch (Exception e)
            {
                logger.LogError(e, "compaction strategy");
            }
            //Console.WriteLine("there are this many booster cookies: " + JsonConvert.SerializeObject(session.Execute("Select count(*) from " + TABLE_NAME_SECONDS + " where ProductId = 'BOOSTER_COOKIE' and Timestamp > '2021-12-07'").FirstOrDefault()));
        }

        public static Table<AggregatedQuickStatus> GetDaysTable(ISession session)
        {
            return new Table<AggregatedQuickStatus>(session, new MappingConfiguration(), TABLE_NAME_DAILY);
        }
        public static Table<AggregatedQuickStatus> GetNewDaysTable(ISession session)
        {
            return new Table<AggregatedQuickStatus>(session, new MappingConfiguration(), TABLE_NAME_DAILY_NEW);
        }

        public static Table<AggregatedQuickStatus> GetHoursTable(ISession session)
        {
            return new Table<AggregatedQuickStatus>(session, new MappingConfiguration(), TABLE_NAME_HOURLY);
        }

        public static Table<AggregatedQuickStatus> GetMinutesTable(ISession session)
        {
            return new Table<AggregatedQuickStatus>(session, new MappingConfiguration(), TABLE_NAME_MINUTES_LEGACY);
        }

        public static Table<StorageQuickStatus> GetSmalestTable(ISession session)
        {
            return new Table<StorageQuickStatus>(session, new MappingConfiguration(), TABLE_NAME_SECONDS);
        }
        public static Table<SplitAggregatedQuickStatus> GetSplitHoursTable(ISession session)
        {
            var mapping = new MappingConfiguration().Define(
                new Map<SplitAggregatedQuickStatus>()
                    .PartitionKey(f => f.ProductId, f => f.QuaterId)
                    .ClusteringKey(f => f.TimeStamp)
                    .Column(f => f.BuyOrders, cm => cm.Ignore())
                    .Column(f => f.SellOrders, cm => cm.Ignore())
                    .TableName(TABLE_NAME_HOURLY)
            );
            return new Table<SplitAggregatedQuickStatus>(session, mapping, TABLE_NAME_HOURLY);
        }


        public static Table<AggregatedQuickStatus> RecentHoursTable(ISession session)
        {
            var mapping = new MappingConfiguration().Define(
                new Map<AggregatedQuickStatus>()
                    .PartitionKey(f => f.TimeStamp)
                    .ClusteringKey(f => f.ProductId)
                    .Column(f => f.BuyOrders, cm => cm.Ignore())
                    .Column(f => f.SellOrders, cm => cm.Ignore())
                    .TableName(TABLE_NAME_RECENT_HOURLY)
            );
            return new Table<AggregatedQuickStatus>(session, mapping, TABLE_NAME_RECENT_HOURLY);
        }
        public static Table<SplitAggregatedQuickStatus> GetLegacySplitMinutesTable(ISession session)
        {
            var mapping = new MappingConfiguration().Define(
                new Map<SplitAggregatedQuickStatus>()
                    .PartitionKey(f => f.ProductId, f => f.QuaterId)
                    .ClusteringKey(f => f.TimeStamp)
                    .Column(f => f.BuyOrders, cm => cm.Ignore())
                    .Column(f => f.SellOrders, cm => cm.Ignore())
                    .TableName(TABLE_NAME_MINUTES_LEGACY)
            );
            return new Table<SplitAggregatedQuickStatus>(session, mapping, TABLE_NAME_MINUTES_LEGACY);
        }

        public static Table<FifteenDayAggregatedQuickStatus> GetSplitMinutesTable(ISession session)
        {
            var mapping = new MappingConfiguration().Define(
                new Map<FifteenDayAggregatedQuickStatus>()
                    .PartitionKey(f => f.ProductId, f => f.BucketId)
                    .ClusteringKey(f => f.TimeStamp)
                    .Column(f => f.BuyOrders, cm => cm.Ignore())
                    .Column(f => f.SellOrders, cm => cm.Ignore())
                    .TableName(TABLE_NAME_MINUTES)
            );
            return new Table<FifteenDayAggregatedQuickStatus>(session, mapping, TABLE_NAME_MINUTES);
        }

        public static Table<StorageQuickStatus> GetSplitSmalestTable(ISession session)
        {
            var mapping = new MappingConfiguration().Define(
                new Map<SplitStorageQuickStatus>()
                    .PartitionKey(f => f.ProductId, f => f.WeekId)
                    .ClusteringKey(f => f.TimeStamp)
                    .Column(f => f.BuyOrders, cm => cm.Ignore())
                    .Column(f => f.SellOrders, cm => cm.Ignore())
                    .TableName(TABLE_NAME_SECONDS)
            );
            return new Table<StorageQuickStatus>(session, mapping, TABLE_NAME_SECONDS);
        }

        public async Task AddEntry(BazaarPull pull)
        {
            var session = await GetSession();
            await AddEntry(new List<BazaarPull> { pull }, session);
        }

        public async Task AddEntry(IEnumerable<BazaarPull> pull, ISession session = null, bool useSplit = false)
        {
            if (session == null)
                session = await GetSession();

            //session.CreateKeyspaceIfNotExists("bazaar_quickstatus");
            //session.ChangeKeyspace("bazaar_quickstatus");
            //var mapper = new Mapper(session);
            var table = GetSmalestTable(session);
            var inserts = pull.SelectMany(p => p.Products.Select(item =>
            {
                if (item.QuickStatus == null)
                    throw new NullReferenceException("Quickstatus can't be null " + item.ProductId);
                var flip = new StorageQuickStatus()
                {
                    TimeStamp = p.Timestamp,
                    ProductId = item.ProductId,
                    SerialisedBuyOrders = MessagePack.MessagePackSerializer.Serialize(item.BuySummery),
                    SerialisedSellOrders = MessagePack.MessagePackSerializer.Serialize(item.SellSummary),
                    BuyMovingWeek = item.QuickStatus.BuyMovingWeek,
                    BuyOrdersCount = item.QuickStatus.BuyOrders,
                    BuyPrice = item.QuickStatus.BuyPrice,
                    BuyVolume = item.QuickStatus.BuyVolume,
                    SellMovingWeek = item.QuickStatus.SellMovingWeek,
                    SellOrdersCount = item.QuickStatus.SellOrders,
                    SellPrice = item.QuickStatus.SellPrice,
                    SellVolume = item.QuickStatus.SellVolume,
                    ReferenceId = item.Id
                };
                return flip;
            })).ToList();
            UpdateCurrentStateIfNewer(pull, inserts);
            var splitTable = GetSplitSmalestTable(session);

            Console.WriteLine($"inserting {string.Join(',', pull.Select(p => p.Timestamp))}   at {DateTime.UtcNow}");
            await Task.WhenAll(inserts.GroupBy(i => i.ProductId).Select(async status =>
            {
                var maxTries = 7;
                var statement = new BatchStatement();
                statement.SetBatchType(BatchType.Unlogged);
                foreach (var item in status)
                {
                    statement.Add(table.Insert(item));
                }
                for (int i = 0; i < maxTries; i++)
                    try
                    {
                        await insertConcurrencyLock.WaitAsync();
                        statement.SetConsistencyLevel(ConsistencyLevel.Quorum);
                        statement.SetRoutingKey(splitTable.Insert(status.First()).RoutingKey);
                        await session.ExecuteAsync((IStatement)statement);
                        insertCount.Inc();
                        LastSuccessfullDB = DateTime.UtcNow;
                        return;
                    }
                    catch (Exception e)
                    {
                        insertFailed.Inc();
                        logger.LogError(e, $"storing {status.Key} {status.First().TimeStamp} failed {i} times");
                        await Task.Delay(500 * (i + 1));
                        if (i >= maxTries - 1)
                            throw;
                    }
                    finally
                    {
                        insertConcurrencyLock.Release();
                    }
            }));
            return;
        }

        private void UpdateCurrentStateIfNewer(IEnumerable<BazaarPull> pull, List<StorageQuickStatus> inserts)
        {
            if (inserts.Count <= 0)
                return;
            var incomingTimestamp = pull.Max(p => p.Timestamp);
            lock (currentState)
            {
                if (currentState.Count == 0)
                {
                    currentState = inserts;
                    lastKnownPrices.Update(inserts);
                    logger.LogDebug("Initialized currentState with {Count} entries at {Incoming}.", inserts.Count, incomingTimestamp);
                    return;
                }

                var currentStateTimestamp = currentState.Max(c => c.TimeStamp);
                if (incomingTimestamp > currentStateTimestamp)
                {
                    currentState = inserts;
                    lastKnownPrices.Update(inserts);
                }
                else
                {
                    logger.LogDebug("Skipping currentState update: incoming {Incoming} is older than current {Current}.", incomingTimestamp, currentStateTimestamp);
                }
            }
        }

        public async Task<ISession> GetSession()
        {
            if (_session != null)
                return _session;
            throw new NotImplementedException("the session should be injected from DI");
        }

        public async Task<IEnumerable<AggregatedQuickStatus>> GetStatus(string productId, DateTime start, DateTime end, int count = 1, bool smallestResolution = false, bool includeArchivedOrderbook = false, ConsistencyLevel? consistency = null)
        {
            if (end == default)
                end = DateTime.UtcNow;
            if (start == default)
                start = new DateTime(2020, 3, 10);
            count = Math.Max(count, 1);
            var session = await GetSession();
            var mapper = new Mapper(session);

            if (smallestResolution)
            {
                var result = new List<AggregatedQuickStatus>();
                var limitDate = DateTime.UtcNow - TimeSpan.FromDays(14);
                
                DateTime currentEnd = end;
                int remainingCount = count;

                if (currentEnd > limitDate)
                {
                    DateTime secondsStart = start > limitDate ? start : limitDate;
                    
                    var query = GetSplitSmalestTable(session)
                        .Where(f => f.ProductId == productId && f.TimeStamp <= currentEnd && f.TimeStamp > secondsStart)
                        .OrderByDescending(d => d.TimeStamp).Take(remainingCount);
                    if (consistency.HasValue)
                        query.SetConsistencyLevel(consistency.Value);
                    var secsQuery = await query.ExecuteAsync().ConfigureAwait(false);
                    
                    var secs = secsQuery.ToList().Select(s => new AggregatedQuickStatus(s)).ToList();
                    result.AddRange(secs);
                    
                    remainingCount -= secs.Count;
                    currentEnd = limitDate;
                }
                
                if (start < limitDate && remainingCount > 0)
                {
                    var mins = await LoadMinuteHistory(session, productId, start, currentEnd, remainingCount, consistency).ConfigureAwait(false);
                    result.AddRange(mins);
                    remainingCount -= mins.Count;
                }

                if (!includeArchivedOrderbook)
                {
                    foreach(var s in result) 
                    {
                        s.SerialisedBuyOrders = null;
                        s.SerialisedSellOrders = null;
                    }
                }

                if (result.Count == 0 && start > DateTime.UtcNow - TimeSpan.FromMinutes(5))
                {
                    var fallbackSecs = currentState.Where(c => c.ProductId == productId).Select(c => new AggregatedQuickStatus(c)).ToList();
                    if (!includeArchivedOrderbook)
                    {
                        foreach(var s in fallbackSecs) 
                        {
                            s.SerialisedBuyOrders = null;
                            s.SerialisedSellOrders = null;
                        }
                    }
                    return fallbackSecs;
                }
                LastSuccessfullDB = DateTime.UtcNow;
                return result;
            }

            string tableName = GetTable(start, end, DateTime.UtcNow);
            //return await GetSmalestTable(session).Where(f => f.ProductId == productId && f.TimeStamp <= end && f.TimeStamp > start).Take(count).ExecuteAsync();
            if (tableName == TABLE_NAME_SECONDS)
            {
                var query = GetSplitSmalestTable(session).Where(f => f.ProductId == productId && f.TimeStamp <= end && f.TimeStamp > start)
                    .OrderByDescending(d => d.TimeStamp).Take(count);
                if (consistency.HasValue)
                    query.SetConsistencyLevel(consistency.Value);
                var result = (await query.ExecuteAsync().ConfigureAwait(false))
                    .ToList().Select(s => new AggregatedQuickStatus(s));
                if (result.Count() == 0 && start > DateTime.UtcNow - TimeSpan.FromMinutes(5))
                {
                    return currentState.Where(c => c.ProductId == productId).Select(c => new AggregatedQuickStatus(c));
                }
                LastSuccessfullDB = DateTime.UtcNow;
                return result;
            }
            if (tableName == TABLE_NAME_DAILY_NEW)
                return await mapper.FetchAsync<AggregatedQuickStatus>(CreateReadCql("SELECT * FROM " + tableName
                    + " where ProductId = ? and TimeStamp > ? and TimeStamp <= ? Order by Timestamp DESC LIMIT " + count,
                    consistency, productId, start, end)).ConfigureAwait(false);
            if (tableName == TABLE_NAME_MINUTES)
                return await LoadMinuteHistory(session, productId, start, end, count, consistency).ConfigureAwait(false);
            var quarterId = SplitAggregatedQuickStatus.GetQuarterId(end);
            var loadedFlip = await mapper.FetchAsync<SplitAggregatedQuickStatus>(CreateReadCql("SELECT * FROM " + tableName
                    + " where ProductId = ? and TimeStamp > ? and TimeStamp <= ? and QuaterId = ? Order by Timestamp DESC LIMIT " + count,
                    consistency, productId, start, end, quarterId)).ConfigureAwait(false);
            return loadedFlip.ToList();
        }

        private const int DEPTH_EXPORT_PAGE_SIZE = 1000;

        /// <summary>
        /// Streams (start, end] in ascending order for the compact depth export, at the same cadence
        /// as <c>GetStatus(smallestResolution: true)</c>: legacy table, 30-day S3 blocks, 15-day minute buckets
        /// and finally the seconds table for the last 14 days. Everything is read lazily, one page or block at a time,
        /// so the first byte can be sent early; tiers overlap only at their boundaries and a row is dropped when an
        /// older tier already emitted that second. Rows keep their serialised order books.
        /// </summary>
        public IAsyncEnumerable<DepthSnapshot> StreamDepthSnapshots(string productId, DateTime start, DateTime end, CancellationToken ct = default)
            => DropNotAfterPrevious(StreamDepthTiers(productId, start, end, ct));

        /// <summary>Drops rows whose second is not after the previous emitted row (tier boundary overlaps).</summary>
        internal static async IAsyncEnumerable<DepthSnapshot> DropNotAfterPrevious(IAsyncEnumerable<DepthSnapshot> source,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            var last = long.MinValue;
            await foreach (var snapshot in source.WithCancellation(ct).ConfigureAwait(false))
            {
                if (snapshot.UnixSeconds <= last)
                    continue;
                last = snapshot.UnixSeconds;
                yield return snapshot;
            }
        }

        private async IAsyncEnumerable<DepthSnapshot> StreamDepthTiers(string productId, DateTime start, DateTime end,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            var session = await GetSession().ConfigureAwait(false);
            var limitDate = DateTime.UtcNow - TimeSpan.FromDays(14);
            if (start < limitDate)
            {
                await foreach (var snapshot in StreamOlderDepth(session, productId, start, end < limitDate ? end : limitDate, ct).ConfigureAwait(false))
                    yield return snapshot;
            }
            if (end <= limitDate)
                yield break;
            var from = start > limitDate ? start : limitDate;
            var table = GetSplitSmalestTable(session); // built once so the statement is prepared once, not per page
            byte[] pagingState = null;
            do
            {
                ct.ThrowIfCancellationRequested();
                var query = table
                    .Where(f => f.ProductId == productId && f.TimeStamp <= end && f.TimeStamp > from)
                    .OrderBy(d => d.TimeStamp);
                query.SetConsistencyLevel(ConsistencyLevel.Quorum);
                query.SetPageSize(DEPTH_EXPORT_PAGE_SIZE);
                query.SetAutoPage(false);
                if (pagingState != null && pagingState.Length != 0)
                    query.SetPagingState(pagingState);
                var page = await query.ExecutePagedAsync().ConfigureAwait(false);
                foreach (var row in page)
                    yield return DepthSnapshot.From(row);
                pagingState = page.PagingState;
            }
            while (pagingState != null && pagingState.Length != 0);
            LastSuccessfullDB = DateTime.UtcNow;
        }

        /// <summary>Reads page by page through <paramref name="guard"/>, which ends the stream by returning null.</summary>
        private static async IAsyncEnumerable<T> FetchPaged<T>(Mapper mapper, string query, ConsistencyLevel consistency, Func<Func<Task<IPage<T>>>, Task<IPage<T>>> guard, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct, params object[] values)
        {
            byte[] pagingState = null;
            do
            {
                ct.ThrowIfCancellationRequested();
                var state = pagingState;
                var cql = CreateReadCql(query, consistency, values);
                cql.WithOptions(o => { o.SetPageSize(DEPTH_EXPORT_PAGE_SIZE); if (state != null) o.SetPagingState(state); });
                var page = await guard(() => mapper.FetchPageAsync<T>(cql)).ConfigureAwait(false);
                if (page == null)
                    yield break;
                foreach (var row in page)
                    yield return row;
                pagingState = page.PagingState;
            }
            while (pagingState != null && pagingState.Length != 0);
        }

        private async IAsyncEnumerable<DepthSnapshot> StreamOlderDepth(ISession session, string productId, DateTime start, DateTime end,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
        {
            var mapper = new Mapper(session);
            for (var quarter = SplitAggregatedQuickStatus.GetQuarterId(start); quarter <= SplitAggregatedQuickStatus.GetQuarterId(end.AddTicks(-1)); quarter++)
                await foreach (var row in FetchPaged<SplitAggregatedQuickStatus>(mapper, "SELECT * FROM " + TABLE_NAME_MINUTES_LEGACY
                    + " where ProductId = ? and TimeStamp > ? and TimeStamp <= ? and QuaterId = ? Order by Timestamp ASC", ConsistencyLevel.Quorum, ReadLegacyAsync, ct, productId, start, end, (short)quarter).ConfigureAwait(false))
                    yield return DepthSnapshot.From(row);

            if (blobStore != null && blobStore.IsEnabled)
            {
                var coldCutoff = DateTime.UtcNow.AddDays(-retentionHotDays);
                if (start < coldCutoff)
                {
                    foreach (var bucketId in GetThirtyDayArchiveBucketIdsDescending(start, end < coldCutoff ? end : coldCutoff).Reverse())
                    {
                        ct.ThrowIfCancellationRequested();
                        ArchivedMinuteBlock block = null;
                        try
                        {
                            block = await blobStore.ReadBlobAsync(productId, bucketId, ct).ConfigureAwait(false);
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            logger?.LogWarning(ex, "Cold-tier read failed for {Product} bucket {Bucket} during depth export.", productId, bucketId);
                        }
                        if (block == null)
                            continue;
                        foreach (var snapshot in DepthSnapshot.FromBlock(block, start, end))
                            yield return snapshot;
                    }
                }
            }

            foreach (var bucketId in GetFifteenDayBucketIdsDescending(start, end).Reverse())
                await foreach (var row in FetchPaged<FifteenDayAggregatedQuickStatus>(mapper, "SELECT * FROM " + TABLE_NAME_MINUTES
                    + " where ProductId = ? and TimeStamp > ? and TimeStamp <= ? and BucketId = ? Order by Timestamp ASC", ConsistencyLevel.Quorum, read => read(), ct, productId, start, end, bucketId).ConfigureAwait(false))
                    yield return DepthSnapshot.From(row);
        }

        internal static string GetTable(DateTime start, DateTime end, DateTime now)
        {
            var length = (end - start);
            // the seconds table only keeps SECONDS_RETENTION_SECONDS, older short ranges come from the 5-minute tier
            if (length < TimeSpan.FromHours(1))
                return start < now.AddSeconds(-SECONDS_RETENTION_SECONDS) ? TABLE_NAME_MINUTES : TABLE_NAME_SECONDS;  // one every 10/20 seconds
            if (length < TimeSpan.FromHours(24))
                return TABLE_NAME_MINUTES; // 1 per 5 min
            if (length < TimeSpan.FromDays(7.01f))
                return TABLE_NAME_HOURLY; // 1 per 2 hours
            return TABLE_NAME_DAILY; // one daily
        }

        private static async Task<List<AggregatedQuickStatus>> LoadRecentHoursPartition(Table<AggregatedQuickStatus> table, DateTime start)
        {
            var results = new List<AggregatedQuickStatus>();
            byte[] pagingState = null;

            do
            {
                var query = table.Where(t => t.TimeStamp == start);
                query.SetPageSize(RECENT_HOURS_PAGE_SIZE);
                query.SetAutoPage(false);
                if (pagingState != null && pagingState.Length != 0)
                    query.SetPagingState(pagingState);

                var page = await query.ExecutePagedAsync().ConfigureAwait(false);
                results.AddRange(page);
                pagingState = page.PagingState;
            }
            while (pagingState != null && pagingState.Length != 0);

            return results;
        }

        internal async Task<IEnumerable<ItemPriceMovement>> GetMovement(int hours, bool usebuyOrders)
        {
            var table = RecentHoursTable(await GetSession());
            var start = (DateTime.UtcNow - TimeSpan.FromHours(hours)).RoundDown(TimeSpan.FromHours(2)); // hourly view is saved every 2 hours
            var prices = await LoadRecentHoursPartition(table, start);
            if (prices.Count() == 0)
            {
                // try with more recent data
                start = (DateTime.UtcNow - TimeSpan.FromHours(hours - 2)).RoundDown(TimeSpan.FromHours(2));
                prices = await LoadRecentHoursPartition(table, start);
            }
            var currentLookup = currentState.GroupBy(c=>c.ProductId).Select(g=>g.First()).ToDictionary(c => c.ProductId, c => c);
            return prices
                .GroupBy(p => p.ProductId).Select(g => g.FirstOrDefault())
                .Select(p =>
            {
                var item = new ItemPriceMovement
                {
                    ItemId = p.ProductId,
                    PreviousPrice = p.BuyPrice,
                    CurrentPrice = currentLookup[p.ProductId].BuyPrice,
                    Volume = currentLookup[p.ProductId].BuyVolume,
                };
                if (usebuyOrders)
                {
                    item.PreviousPrice = p.SellPrice;
                    item.CurrentPrice = currentLookup[p.ProductId].SellPrice;
                    item.Volume = currentLookup[p.ProductId].SellVolume;
                }
                return item;
            });
        }
    }
}
