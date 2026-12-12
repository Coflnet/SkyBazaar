using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using dev;
using System.Collections.Generic;
using System;

namespace Coflnet.Sky.SkyAuctionTracker.Services
{

    public class BazaarBackgroundService : BackgroundService
    {
        private BazaarService bazaarService;
        private OrderBookService orderBookService;
        private IConfiguration config;
        private ILogger<BazaarBackgroundService> logger;

        Prometheus.Counter consumeCounter = Prometheus.Metrics.CreateCounter("sky_bazaar_consume_counter", "How many message batches were consumed from kafka");

        public BazaarBackgroundService(
            IConfiguration config, ILogger<BazaarBackgroundService> logger, OrderBookService orderBookService, BazaarService bazaarService)
        {
            this.config = config;
            this.logger = logger;
            this.orderBookService = orderBookService;
            this.bazaarService = bazaarService;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var matching = RunMatching(stoppingToken);
            var history = RunHistory(stoppingToken);
            // Surface a startup failure even while the other consumer keeps running.
            await Task.WhenAny(matching, history).Unwrap();
            await Task.WhenAll(matching, history);
        }

        private async Task RunMatching(CancellationToken stoppingToken)
        {
            await orderBookService.Load(stoppingToken);
            if (!orderBookService.IsReady)
                throw new InvalidOperationException("Bazaar ledger restore failed");

            // The first assignment starts at the head. On restart, ignore committed backlog
            // from before this ledger was restored, just as we ignore observations during load.
            var restored = DateTime.UtcNow;
            var recovery = orderBookService.RecoverPublications(stoppingToken);
            var matching = Consume(config["KAFKA:CONSUMER_GROUP"] + "-matching", AutoOffsetReset.Latest, 1,
                pulls => Match(pulls, restored), stoppingToken);
            await recovery;
            await matching;
        }

        internal async Task Match(IEnumerable<BazaarPull> pulls, DateTime restored)
        {
            foreach (var pull in pulls)
            {
                if (pull.Timestamp < restored || pull.Timestamp < DateTime.UtcNow.AddHours(-2))
                {
                    BazaarTelemetry.Observation(logger, "kafka", null, pull.Timestamp, "expired");
                    continue;
                }
                try
                {
                    await orderBookService.BazaarPull(pull);
                }
                catch (Exception e)
                {
                    // A bad snapshot must not prevent the next full snapshot from matching.
                    logger.LogError(e, "Order matching failed for {Timestamp}", pull.Timestamp);
                }
            }
        }

        private async Task RunHistory(CancellationToken stoppingToken)
        {
            await bazaarService.Create();
            // Keep the original group's offsets. Slow history writes must not hold up matching.
            await Consume(config["KAFKA:CONSUMER_GROUP"], AutoOffsetReset.Earliest, 5, async bazaar =>
            {
                consumeCounter.Inc();
                var session = await bazaarService.GetSession();
                await bazaarService.AddEntry(bazaar, session);
                await bazaarService.CheckAggregation(session, bazaar);
            }, stoppingToken);
        }

        private Task Consume(string group, AutoOffsetReset start, int batchSize,
            Func<IEnumerable<BazaarPull>, Task> process, CancellationToken stoppingToken)
        {
            var backoff = new ConsumeBackoff();
            return ConsumeRetryLoop.RunAsync(
                () => Kafka.KafkaConsumer.ConsumeBatch<BazaarPull>(config, config["TOPICS:BAZAAR"], async batch =>
                {
                    await process(batch);
                    backoff.Reset();
                }, stoppingToken, group, batchSize, start),
                backoff,
                (error, delay) => logger.LogError(error, "Bazaar consumer {Group} failed, retrying in {Delay}", group, delay),
                Task.Delay,
                stoppingToken);
        }
    }
}
