using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Cassandra;
using Coflnet.Sky.SkyBazaar.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using NUnit.Framework;
using StackExchange.Redis;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

public class LegacyTableAuditTests
{
    private const string Listed = "LISTED";
    private const string Delisted = "DELISTED";
    private const int Bucket = 40;
    private const string SweepCompleteKey = "bazaar_archive:v2:sweep_complete";

    private Dictionary<(string, short), List<AggregatedQuickStatus>> table;
    private ConcurrentDictionary<string, string> redisKeys;
    private Dictionary<(string, int), ArchivedMinuteBlock> blobs;
    private List<int> writes;
    private Func<ArchivedMinuteBlock, bool> writeFails;
    private IBlobHistoryStore store;
    private IConnectionMultiplexer redis;
    private FakeSession session;

    [SetUp]
    public void Setup()
    {
        table = new();
        redisKeys = new();
        blobs = new();
        writes = new();
        writeFails = _ => false;
        store = MakeStore();
        redis = MakeRedis();
        session = new FakeSession();
    }

    // ---- fakes ----

    /// <summary>A database that knows which tables exist and rejects queries on others like Scylla does.</summary>
    private sealed class FakeSession
    {
        public readonly HashSet<string> Tables = new() { "quickstatusmin", "quickstatusmin15day", "quickstatushourly", "quickstatusrecent3" };
        public readonly ConcurrentQueue<string> Queries = new();
        public bool SchemaQueryFails;
        public bool DropFails;
        public readonly ISession Object;
        private static readonly ICluster cluster = Cluster.Builder().AddContactPoint("127.0.0.1").Build();

        public FakeSession()
        {
            var mock = new Mock<ISession>();
            mock.SetupGet(s => s.Keyspace).Returns("bazaar_quickstatus");
            mock.SetupGet(s => s.BinaryProtocolVersion).Returns(4);
            // LINQ reads its request options from here; the cluster is never connected
            mock.SetupGet(s => s.Cluster).Returns(cluster);
            mock.Setup(s => s.PrepareAsync(It.IsAny<string>())).Returns<string>(PrepareAsync);
            mock.Setup(s => s.ExecuteAsync(It.IsAny<IStatement>())).Returns<IStatement>(ExecuteAsync);
            mock.Setup(s => s.ExecuteAsync(It.IsAny<IStatement>(), It.IsAny<string>())).Returns<IStatement, string>((s, _) => ExecuteAsync(s));
            Object = mock.Object;
        }

        public int LegacyReads => Queries.Count(IsLegacyRead);

        private static bool IsLegacyRead(string cql) => cql.StartsWith("SELECT") && TableOf(cql) == "quickstatusmin";

        private static string TableOf(string cql)
        {
            var words = cql.ToLowerInvariant().Replace("\"", "").Split(new[] { ' ', '(' }, StringSplitOptions.RemoveEmptyEntries);
            return words[Array.FindIndex(words, w => w is "from" or "into" or "exists") + 1];
        }

        private Task<PreparedStatement> PrepareAsync(string cql)
        {
            Queries.Enqueue(cql);
            if (!Tables.Contains(TableOf(cql)))
                throw new InvalidQueryException("unconfigured table " + TableOf(cql));
            var prepared = new Mock<PreparedStatement>();
            prepared.Setup(p => p.Bind(It.IsAny<object[]>())).Returns(() => new BoundStatement());
            return Task.FromResult(prepared.Object);
        }

        private Task<RowSet> ExecuteAsync(IStatement statement)
        {
            if (statement is not SimpleStatement simple)
                return Task.FromResult(new RowSet());
            Queries.Enqueue(simple.QueryString);
            if (simple.QueryString.StartsWith("DROP TABLE"))
                return Drop(TableOf(simple.QueryString));
            if (SchemaQueryFails)
                throw new NoHostAvailableException(new Dictionary<System.Net.IPEndPoint, Exception>());
            return Task.FromResult(Rows(simple.QueryValues.Skip(1).Cast<string>().Where(Tables.Contains)));
        }

        private Task<RowSet> Drop(string name)
        {
            if (DropFails)
                throw new OperationTimedOutException(new System.Net.IPEndPoint(0, 0), 1);
            Tables.Remove(name);
            return Task.FromResult(new RowSet());
        }

        private static RowSet Rows(IEnumerable<string> names)
        {
            var rows = names.Select(n =>
            {
                var row = new Mock<Row>();
                row.Setup(r => r.GetValue<string>("table_name")).Returns(n);
                return row.Object;
            }).ToList();
            var set = new Mock<RowSet>();
            set.Setup(s => s.GetEnumerator()).Returns(() => rows.GetEnumerator());
            return set.Object;
        }
    }

    private sealed class FakeAudit : LegacyTableAudit
    {
        private readonly LegacyTableAuditTests test;
        public readonly List<(string Product, short Quarter)> Loaded = new();
        public readonly List<int> Listed = new();
        public Action<int> OnList = _ => { };
        public Action<string> OnLoad = _ => { };

        public FakeAudit(LegacyTableAuditTests test, string consistency)
            : base(test.NewBazaar(), test.store, test.redis, Config(("HISTORY_ARCHIVE:LEGACY_AUDIT_ENABLED", "true"),
                ("HISTORY_ARCHIVE:LEGACY_AUDIT_PARTITION_PAUSE_MS", "0"), ("HISTORY_ARCHIVE:LEGACY_AUDIT_CONSISTENCY", consistency)), NullLogger.Instance)
        {
            this.test = test;
        }

        public Task Run(CancellationToken ct = default) => RunAsync(DateTime.UtcNow.AddMinutes(5), ct);

        protected override Task<List<(string ProductId, short QuarterId)>> ListPartitionsAsync(LegacyTokenRange range, ConsistencyLevel level, CancellationToken ct)
        {
            Listed.Add(range.Index);
            OnList(range.Index);
            return Task.FromResult(test.table.Keys.Where(k => InRange(k, range)).ToList());
        }

        protected override Task<List<AggregatedQuickStatus>> LoadPartitionAsync(string product, short quarter, ConsistencyLevel level, CancellationToken ct)
        {
            Loaded.Add((product, quarter));
            OnLoad(product);
            return Task.FromResult(test.table[(product, quarter)].ToList());
        }

        private static bool InRange((string, short) key, LegacyTokenRange range)
        {
            var token = RangeOf(key.Item1);
            return token == range.Index;
        }
    }

    /// <summary>Products are placed in fixed token ranges so the order of the scan is known.</summary>
    private static int RangeOf(string product) => product == Delisted ? 700 : 100;

    private static IConfiguration Config(params (string Key, string Value)[] values)
        => new ConfigurationBuilder().AddInMemoryCollection(values.ToDictionary(v => v.Key, v => v.Value)).Build();

    private BazaarService NewBazaar(params (string, string)[] config)
        => new(Config(config), NullLogger<BazaarService>.Instance, session.Object, store);

    private FakeAudit NewAudit(string consistency = "ALL") => new(this, consistency);

    private IBlobHistoryStore MakeStore()
    {
        var mock = new Mock<IBlobHistoryStore>();
        mock.SetupGet(s => s.IsEnabled).Returns(true);
        mock.Setup(s => s.ReadBlobUncachedAsync(It.IsAny<string>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns<string, int, CancellationToken>((p, b, _) => Task.FromResult(blobs.TryGetValue((p, b), out var blob) ? RoundTrip(blob) : null));
        mock.Setup(s => s.WriteBlobAsync(It.IsAny<ArchivedMinuteBlock>(), It.IsAny<CancellationToken>()))
            .Returns<ArchivedMinuteBlock, CancellationToken>((b, _) =>
            {
                if (writeFails(b))
                    throw new InvalidOperationException("R2 unavailable");
                writes.Add(b.BucketId);
                blobs[(b.ProductId, b.BucketId)] = RoundTrip(b);
                return Task.CompletedTask;
            });
        return mock.Object;
    }

    private IConnectionMultiplexer MakeRedis()
    {
        var db = new Mock<IDatabase>();
        db.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, CommandFlags>((k, _) => Task.FromResult(redisKeys.TryGetValue(k, out var v) ? (RedisValue)v : RedisValue.Null));
        db.Setup(d => d.KeyExistsAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, CommandFlags>((k, _) => Task.FromResult(redisKeys.ContainsKey(k)));
        db.Setup(d => d.KeyDeleteAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, CommandFlags>((k, _) => Task.FromResult(redisKeys.TryRemove(k, out var _)));
        db.Setup(d => d.StringSetAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<Expiration>(), It.IsAny<ValueCondition>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, RedisValue, Expiration, ValueCondition, CommandFlags>((k, v, _, _, _) => { redisKeys[k] = v; return Task.FromResult(true); });
        var mock = new Mock<IConnectionMultiplexer>();
        mock.Setup(r => r.GetDatabase(It.IsAny<int>(), It.IsAny<object>())).Returns(db.Object);
        return mock.Object;
    }

    private static ArchivedMinuteBlock RoundTrip(ArchivedMinuteBlock b)
        => MessagePack.MessagePackSerializer.Deserialize<ArchivedMinuteBlock>(MessagePack.MessagePackSerializer.Serialize(b));

    private static AggregatedQuickStatus Row(DateTime time, short count = 30, bool books = true, double price = 10)
    {
        var row = new AggregatedQuickStatus { TimeStamp = time, Count = count, BuyPrice = price, SellPrice = price - 1, MaxBuy = (float)price, MinSell = 1, ReferenceId = 7 };
        if (!books)
            return row;
        row.BuyOrders = new[] { new BuyOrder { Amount = 3, PricePerUnit = price } };
        row.SellOrders = new[] { new SellOrder { Amount = 2, PricePerUnit = price - 1 } };
        return row;
    }

    private static DateTime Time(int bucket, int row = 0) => ArchivedMinuteBlock.BucketStart(bucket).AddDays(1).AddMinutes(5 * row).AddMilliseconds(123);

    private static List<AggregatedQuickStatus> Rows(int bucket, int n = 3) => Enumerable.Range(0, n).Select(i => Row(Time(bucket, i))).ToList();

    private void AddLegacy(string product, params AggregatedQuickStatus[] rows)
    {
        foreach (var group in rows.GroupBy(r => SplitAggregatedQuickStatus.GetQuarterId(r.TimeStamp)))
            table.TryAdd((product, group.Key), new());
        foreach (var row in rows)
            table[(product, SplitAggregatedQuickStatus.GetQuarterId(row.TimeStamp))].Add(row);
    }

    private void Archive(string product, int bucket, IEnumerable<AggregatedQuickStatus> rows)
        => blobs[(product, bucket)] = ArchivedMinuteBlock.FromRows(product, bucket, rows.ToList());

    private LegacyAuditState Marker => LegacyAuditState.Parse(redisKeys.GetValueOrDefault(LegacyTableAudit.CompleteKey));
    private LegacyAuditState State => LegacyAuditState.Parse(redisKeys.GetValueOrDefault(LegacyTableAudit.StateKey));

    // ---- audit ----

    [Test]
    public async Task CompleteArchive_WritesMarkerWithCounts_AndRewritesNothing()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        Archive(Listed, Bucket, Rows(Bucket));
        await NewAudit().Run();
        Assert.That(writes, Is.Empty);
        Assert.That(Marker.IsProof, Is.True);
        Assert.That(Marker.Completed, Is.EqualTo(DateTime.UtcNow).Within(TimeSpan.FromMinutes(1)));
        Assert.That((Marker.Partitions, Marker.Rows, Marker.Missing, Marker.Mismatched), Is.EqualTo((1L, 3L, 0L, 0L)));
        Assert.That(State, Is.Null, "the progress is gone, a deleted marker starts a full new scan");
    }

    [Test]
    public async Task DelistedProduct_IsFoundInTheTableAndArchived()
    {
        AddLegacy(Delisted, Rows(Bucket).ToArray());
        await NewAudit().Run();
        Assert.That(blobs[(Delisted, Bucket)].ToRows().Select(r => r.TimeStamp), Is.EqualTo(Rows(Bucket).Select(r => r.TimeStamp)));
        Assert.That((Marker.Missing, Marker.RepairedBuckets), Is.EqualTo((3L, 1L)));
        Assert.That(Marker.IsProof, Is.True);
    }

    [Test]
    public async Task DataBehindALongGap_IsArchived()
    {
        // the sweep stops after 6 empty buckets, these are 20 apart
        AddLegacy(Listed, Rows(Bucket).Concat(Rows(Bucket - 20)).ToArray());
        Archive(Listed, Bucket, Rows(Bucket));
        await NewAudit().Run();
        Assert.That(writes, Is.EqualTo(new[] { Bucket - 20 }));
        Assert.That(blobs, Contains.Key((Listed, Bucket - 20)));
        Assert.That(Marker.IsProof, Is.True);
    }

    [Test]
    public async Task ValueMismatch_IsDetected_NotOverwritten_AndWithholdsTheMarker()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        var changed = Rows(Bucket);
        changed[1].BuyVolume = 999;
        Archive(Listed, Bucket, changed);
        await NewAudit().Run();
        Assert.That(Marker, Is.Null);
        Assert.That(State.Remaining, Is.EqualTo(new[] { RangeOf(Listed) }), "only the open range is scanned again");
        Assert.That(writes, Is.Empty, "neither row is better, so the archived one stays");
    }

    [Test]
    public async Task OrderBookMismatch_IsDetected()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        var changed = Rows(Bucket);
        changed[1].SerialisedBuyOrders = changed[1].SerialisedBuyOrders.Reverse().ToArray();
        Archive(Listed, Bucket, changed);
        await NewAudit().Run();
        Assert.That(Marker, Is.Null);
    }

    [Test]
    public async Task IncompleteBlob_IsMerged_KeepingBetterArchivedRows()
    {
        var better = Row(Time(Bucket, 0).AddSeconds(9), count: 30, price: 77);
        var onlyArchived = Row(Time(Bucket, 50), price: 88);
        Archive(Listed, Bucket, new[] { better, Row(Time(Bucket, 1), count: 5), onlyArchived });
        AddLegacy(Listed, Row(Time(Bucket, 0), count: 12), Row(Time(Bucket, 1)), Row(Time(Bucket, 2)));
        await NewAudit().Run();
        var stored = blobs[(Listed, Bucket)].ToRows().ToList();
        Assert.That(stored.Select(r => r.TimeStamp), Is.EqualTo(new[] { better.TimeStamp, Time(Bucket, 1), Time(Bucket, 2), onlyArchived.TimeStamp }));
        Assert.That(stored.Select(r => r.Count), Is.All.EqualTo(30));
        Assert.That(stored[0].BuyPrice, Is.EqualTo(77));
        Assert.That((Marker.Missing, Marker.Mismatched, Marker.Superseded), Is.EqualTo((1L, 1L, 1L)));
        Assert.That(Marker.IsProof, Is.True);
    }

    [Test]
    public async Task ArchivedOrderBooks_AreNotReplacedByARowWithoutThem()
    {
        Archive(Listed, Bucket, new[] { Row(Time(Bucket), count: 10) });
        AddLegacy(Listed, Row(Time(Bucket), count: 30, books: false));
        await NewAudit().Run();
        Assert.That(writes, Is.Empty);
        Assert.That(Marker, Is.Null);
    }

    [Test]
    public async Task V1Blob_IsUpgraded()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        var v1 = ArchivedMinuteBlock.FromRows(Listed, Bucket, Rows(Bucket));
        v1.FormatVersion = 1;
        v1.SerialisedBuyOrders = v1.SerialisedSellOrders = null;
        v1.ReferenceId = v1.TimestampDeltasMs = null;
        blobs[(Listed, Bucket)] = v1;
        await NewAudit().Run();
        Assert.That(blobs[(Listed, Bucket)].FormatVersion, Is.EqualTo(2));
        Assert.That(blobs[(Listed, Bucket)].ReferenceId, Is.All.EqualTo(7));
        Assert.That((Marker.Mismatched, Marker.IsProof), Is.EqualTo((3L, true)));
    }

    [Test]
    public async Task ErrorWhileReadingAPartition_WithholdsMarker_AndIsRetriedAlone()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        AddLegacy(Delisted, Rows(Bucket).ToArray());
        var audit = NewAudit();
        audit.OnLoad = p => { if (p == Listed) throw new InvalidOperationException("replica down"); };
        await audit.Run();
        Assert.That(Marker, Is.Null);
        Assert.That(State.Remaining, Is.EqualTo(new[] { RangeOf(Listed) }));
        Assert.That(blobs, Contains.Key((Delisted, Bucket)), "the rest is still audited");

        audit.OnLoad = _ => { };
        audit.Loaded.Clear();
        await audit.Run();
        Assert.That(audit.Loaded.Select(l => l.Product), Is.EqualTo(new[] { Listed }));
        Assert.That((Marker.IsProof, Marker.Partitions, Marker.Errors), Is.EqualTo((true, 2L, 0L)));
    }

    [Test]
    public async Task ErrorWhileListingOrArchiving_WithholdsMarker()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        writeFails = _ => true;
        var audit = NewAudit();
        audit.OnList = i => { if (i == 5) throw new InvalidOperationException("timeout"); };
        await audit.Run();
        Assert.That(Marker, Is.Null);
        Assert.That(State.Remaining, Is.EqualTo(new[] { 5, RangeOf(Listed) }));
    }

    [Test]
    public async Task RepeatedErrors_PauseTheAuditUntilTheNextSweep()
    {
        var audit = NewAudit();
        audit.OnList = _ => throw new InvalidOperationException("node down");
        await audit.Run();
        Assert.That(audit.Listed, Has.Count.EqualTo(3));
        Assert.That(State.Remaining, Has.Count.EqualTo(LegacyTableAudit.RangeCount - 3));
    }

    [Test]
    public async Task Restart_ContinuesAfterTheLastFinishedRange()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        AddLegacy(Delisted, Rows(Bucket).ToArray());
        using var shutdown = new CancellationTokenSource();
        var first = NewAudit();
        first.OnLoad = p =>
        {
            if (p != Delisted)
                return;
            shutdown.Cancel();
            throw new OperationCanceledException(shutdown.Token);
        };
        Assert.CatchAsync<OperationCanceledException>(() => first.Run(shutdown.Token));
        Assert.That(Marker, Is.Null);

        var second = NewAudit();
        await second.Run();
        Assert.That(second.Listed, Is.EqualTo(Enumerable.Range(RangeOf(Delisted), LegacyTableAudit.RangeCount - RangeOf(Delisted))));
        Assert.That(second.Loaded.Select(l => l.Product), Is.EqualTo(new[] { Delisted }));
        Assert.That((Marker.IsProof, Marker.Partitions, Marker.Rows), Is.EqualTo((true, 2L, 6L)), "counts of the first run are kept");
    }

    [Test]
    public async Task ChangedConsistency_StartsOver_AndOnlyAllIsProof()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        redisKeys[LegacyTableAudit.StateKey] = new LegacyAuditState { Consistency = ConsistencyLevel.All, Remaining = new() { 1023 } }.Serialise();
        var audit = NewAudit("LOCAL_QUORUM");
        await audit.Run();
        Assert.That(audit.Listed, Has.Count.EqualTo(LegacyTableAudit.RangeCount));
        Assert.That((Marker.Consistency, Marker.IsProof), Is.EqualTo((ConsistencyLevel.LocalQuorum, false)));
    }

    [Test]
    public async Task Audit_IsOffByDefault_AndEndsOnceTheTableIsGone()
    {
        var off = new LegacyTableAudit(NewBazaar(), store, redis, Config(), NullLogger.Instance);
        await off.RunAsync(DateTime.UtcNow.AddMinutes(1), default);
        session.Tables.Remove("quickstatusmin");
        var audit = NewAudit();
        await audit.Run();
        Assert.That(audit.Listed, Is.Empty);
        Assert.That(redisKeys, Is.Empty);
        Assert.That(session.LegacyReads, Is.Zero);
    }

    [Test]
    public void TokenRanges_CoverTheRingWithoutGapOrOverlap()
    {
        var ranges = Enumerable.Range(0, LegacyTableAudit.RangeCount).Select(i => new LegacyTokenRange(i, LegacyTableAudit.RangeCount)).ToList();
        Assert.That(ranges[0].Start, Is.EqualTo(long.MinValue));
        Assert.That(ranges[^1].End, Is.EqualTo(long.MaxValue));
        for (var i = 1; i < ranges.Count; i++)
            Assert.That(ranges[i].Start, Is.EqualTo(ranges[i - 1].End));
        Assert.That(ranges.All(r => r.Start < r.End), Is.True);
        Assert.That(ranges[0].PartitionQuery("t"), Does.Contain(">= ?"));
        Assert.That(ranges[1].PartitionQuery("t"), Does.Contain("> ?"));
    }

    // ---- drop gate ----

    private HistoryArchiveService NewArchive(BazaarService bazaar)
        => new(bazaar, store, redis, Config(("HISTORY_ARCHIVE:DROP_LEGACY_TABLE", "true")), NullLogger<HistoryArchiveService>.Instance);

    private static LegacyAuditState Proof() => new() { Completed = DateTime.UtcNow, Consistency = ConsistencyLevel.All, Partitions = 1, Rows = 1 };

    [Test]
    public async Task Gate_RefusesWithoutAudit_AndLegacyReadsKeepWorking()
    {
        redisKeys[SweepCompleteKey] = "2026-10-24T00:00:00Z";
        var bazaar = NewBazaar(("HISTORY_ARCHIVE:DROP_LEGACY_TABLE", "true"));
        await NewArchive(bazaar).MaybeDropLegacyTableAsync(default);
        Assert.That(session.Tables, Does.Contain("quickstatusmin"));

        await bazaar.LoadLegacyMinuteRowsAsync(Listed, Time(Bucket), Time(Bucket, 1));
        Assert.That(session.LegacyReads, Is.EqualTo(1));
        await bazaar.GetStatus(Listed, Time(Bucket), Time(Bucket, 24), 10);
        Assert.That(session.LegacyReads, Is.EqualTo(2));
    }

    [Test]
    public async Task Gate_RefusesAuditsThatAreNoProof()
    {
        redisKeys[SweepCompleteKey] = "2026-10-24T00:00:00Z";
        foreach (var spoil in new Action<LegacyAuditState>[]
        {
            s => s.Completed = null, s => s.Unresolved = 1, s => s.Errors = 1, s => s.Failed.Add(1), s => s.Remaining.Add(1),
            s => s.Partitions = 0, s => s.Consistency = ConsistencyLevel.LocalQuorum,
        })
        {
            var marker = Proof();
            spoil(marker);
            redisKeys[LegacyTableAudit.CompleteKey] = marker.Serialise();
            await NewArchive(NewBazaar()).MaybeDropLegacyTableAsync(default);
        }
        redisKeys[LegacyTableAudit.CompleteKey] = "2026-12-22";
        await NewArchive(NewBazaar()).MaybeDropLegacyTableAsync(default);
        redisKeys[LegacyTableAudit.CompleteKey] = Proof().Serialise();
        redisKeys.Remove(SweepCompleteKey, out _);
        await NewArchive(NewBazaar()).MaybeDropLegacyTableAsync(default);
        Assert.That(session.Tables, Does.Contain("quickstatusmin"));
    }

    [Test]
    public async Task Gate_DropsWithProof_AndNoPathQueriesTheTableAfterwards()
    {
        redisKeys[SweepCompleteKey] = "2026-10-24T00:00:00Z";
        redisKeys[LegacyTableAudit.CompleteKey] = Proof().Serialise();
        var bazaar = NewBazaar();
        await NewArchive(bazaar).MaybeDropLegacyTableAsync(default);
        Assert.That(session.Tables, Does.Not.Contain("quickstatusmin"));
        Assert.That(redisKeys, Contains.Key("bazaar_archive:legacy_dropped"));

        await UseEveryLegacyPath(bazaar);
        // a later process, also with the drop setting removed again
        await UseEveryLegacyPath(NewBazaar());
        Assert.That(session.LegacyReads, Is.Zero);
    }

    private async Task UseEveryLegacyPath(BazaarService bazaar)
    {
        await bazaar.AggregateHours(session.Object, DateTime.UtcNow.AddHours(-6), Listed);
        await bazaar.LoadLegacyMinuteRowsAsync(Listed, Time(Bucket), Time(Bucket, 1));
        await bazaar.GetStatus(Listed, Time(Bucket), Time(Bucket, 24), 10);
        await foreach (var _ in bazaar.StreamDepthSnapshots(Listed, Time(Bucket), Time(Bucket, 24))) { }
    }

    [Test]
    public async Task HourAggregation_UsesTheLegacyTableWhileItExists()
    {
        await NewBazaar().AggregateHours(session.Object, DateTime.UtcNow.AddHours(-6), Listed);
        Assert.That(session.LegacyReads, Is.GreaterThan(0));
    }

    [Test]
    public async Task FailedDrop_LeavesLegacyReadsWorking()
    {
        redisKeys[SweepCompleteKey] = "2026-10-24T00:00:00Z";
        redisKeys[LegacyTableAudit.CompleteKey] = Proof().Serialise();
        session.DropFails = true;
        var bazaar = NewBazaar();
        await NewArchive(bazaar).MaybeDropLegacyTableAsync(default);
        Assert.That(redisKeys.Keys, Does.Not.Contain("bazaar_archive:legacy_dropped"));
        await bazaar.LoadLegacyMinuteRowsAsync(Listed, Time(Bucket), Time(Bucket, 1));
        Assert.That(session.LegacyReads, Is.EqualTo(1));
    }

    [Test]
    public async Task UnclearSchemaAnswer_CountsAsPresent()
    {
        session.SchemaQueryFails = true;
        Assert.That(await NewBazaar().HasLegacyMinuteTableAsync(), Is.True);
        session.SchemaQueryFails = false;
        session.Tables.Clear();
        Assert.That(await NewBazaar().HasLegacyMinuteTableAsync(), Is.True, "nothing of the keyspace is visible");
    }
}
