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
    private ConcurrentDictionary<string, string> auditedBlobs;
    private MemoryBlobStore store;
    private IConnectionMultiplexer redis;
    private FakeSession session;

    [SetUp]
    public void Setup()
    {
        table = new();
        redisKeys = new();
        auditedBlobs = new();
        store = new();
        redis = MakeRedis();
        session = new FakeSession();
    }

    // ---- fakes ----

    /// <summary>Blob storage with versions: like R2 it refuses a write that names another version than the stored one.</summary>
    private sealed class MemoryBlobStore : IBlobHistoryStore
    {
        private readonly ConcurrentDictionary<(string, int), (string ETag, byte[] Bytes)> objects = new();
        private int version;
        public readonly List<int> Writes = new();
        public Func<Task> BeforeWrite = () => Task.CompletedTask;
        public Action<ArchivedMinuteBlock> OnRead = _ => { };
        public bool IsEnabled => true;
        public string Location { get; set; } = "r2/bucket/prefix/";

        public Task<ArchivedMinuteBlock> ReadBlobAsync(string productId, int bucketId, CancellationToken ct = default) => ReadBlobUncachedAsync(productId, bucketId, ct);

        public Task<ArchivedMinuteBlock> ReadBlobUncachedAsync(string productId, int bucketId, CancellationToken ct = default)
        {
            if (!objects.TryGetValue((productId, bucketId), out var stored))
                return Task.FromResult<ArchivedMinuteBlock>(null);
            var block = MessagePack.MessagePackSerializer.Deserialize<ArchivedMinuteBlock>(stored.Bytes);
            block.ETag = stored.ETag;
            OnRead(block);
            return Task.FromResult(block);
        }

        public async Task<bool> TryWriteBlobAsync(ArchivedMinuteBlock block, string expectedETag, CancellationToken ct = default)
        {
            await BeforeWrite();
            if (objects.GetValueOrDefault((block.ProductId, block.BucketId)).ETag != expectedETag)
                return false;
            Put(block);
            Writes.Add(block.BucketId);
            return true;
        }

        public void Put(ArchivedMinuteBlock block)
            => objects[(block.ProductId, block.BucketId)] = ("v" + ++version, MessagePack.MessagePackSerializer.Serialize(block));

        public bool VersionsUnreadable;
        public Action OnVersionRead = () => { };
        public Task<string> ReadETagAsync(string productId, int bucketId, CancellationToken ct = default)
        {
            OnVersionRead();
            return VersionsUnreadable ? throw new TimeoutException() : Task.FromResult(objects.GetValueOrDefault((productId, bucketId)).ETag);
        }

        public List<AggregatedQuickStatus> Rows(string productId, int bucketId) => ReadBlobUncachedAsync(productId, bucketId).Result?.ToRows().ToList() ?? new();
    }

    /// <summary>A database that knows which tables exist and rejects queries on others like Scylla does.</summary>
    private sealed class FakeSession
    {
        public readonly HashSet<string> Tables = new() { "quickstatusmin", "quickstatusmin15day", "quickstatushourly", "quickstatusrecent3" };
        public readonly ConcurrentQueue<string> Queries = new();
        public bool SchemaQueryFails;
        public bool LegacyReadFails;
        public bool DropFails;
        public Guid LegacyId = Guid.NewGuid();
        private readonly System.Runtime.CompilerServices.ConditionalWeakTable<IStatement, string> bound = new();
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
            Query(cql);
            var prepared = new Mock<PreparedStatement>();
            prepared.Setup(p => p.Bind(It.IsAny<object[]>())).Returns(() =>
            {
                var statement = new BoundStatement();
                bound.Add(statement, cql);
                return statement;
            });
            return Task.FromResult(prepared.Object);
        }

        private void Query(string cql)
        {
            Queries.Enqueue(cql);
            if (LegacyReadFails && IsLegacyRead(cql))
                throw new OperationTimedOutException(new System.Net.IPEndPoint(0, 0), 1);
            if (!Tables.Contains(TableOf(cql)))
                throw new InvalidQueryException("unconfigured table " + TableOf(cql));
        }

        private Task<RowSet> ExecuteAsync(IStatement statement)
        {
            if (bound.TryGetValue(statement, out var cql))
                Query(cql);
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

        private RowSet Rows(IEnumerable<string> names)
        {
            var rows = names.Select(n =>
            {
                var row = new Mock<Row>();
                row.Setup(r => r.GetValue<string>("table_name")).Returns(n);
                row.Setup(r => r.GetValue<Guid>("id")).Returns(LegacyId);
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
        public Action<AggregatedQuickStatus> OnRow = _ => { };

        public FakeAudit(LegacyTableAuditTests test)
            : base(test.NewBazaar(), test.store, test.redis, Config(("HISTORY_ARCHIVE:LEGACY_AUDIT_ENABLED", "true"),
                ("HISTORY_ARCHIVE:LEGACY_AUDIT_PARTITION_PAUSE_MS", "0")), NullLogger.Instance)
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

        protected override async IAsyncEnumerable<AggregatedQuickStatus> StreamPartitionAsync(string product, short quarter, ConsistencyLevel level,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
        {
            Loaded.Add((product, quarter));
            OnLoad(product);
            await Task.Yield();
            foreach (var row in test.table[(product, quarter)])
            {
                OnRow(row);
                yield return row;
            }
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

    private FakeAudit NewAudit() => new(this);

    private IConnectionMultiplexer MakeRedis()
    {
        var db = new Mock<IDatabase>();
        db.Setup(d => d.StringGetAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, CommandFlags>((k, _) => Task.FromResult(redisKeys.TryGetValue(k, out var v) ? (RedisValue)v : RedisValue.Null));
        db.Setup(d => d.KeyExistsAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, CommandFlags>((k, _) => Task.FromResult(redisKeys.ContainsKey(k)));
        bool DeleteKey(RedisKey key)
        {
            if (key == LegacyTableAudit.BlobsKey) auditedBlobs.Clear();
            return redisKeys.TryRemove(key, out _);
        }
        db.Setup(d => d.KeyDeleteAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, CommandFlags>((key, _) => Task.FromResult(DeleteKey(key)));
        db.Setup(d => d.KeyDeleteAsync(It.IsAny<RedisKey[]>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey[], CommandFlags>((keys, _) => Task.FromResult((long)keys.Count(DeleteKey)));
        db.Setup(d => d.HashSetAsync(LegacyTableAudit.BlobsKey, It.IsAny<RedisValue>(), It.IsAny<RedisValue>(), It.IsAny<When>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, RedisValue, RedisValue, When, CommandFlags>((_, f, v, _, _) => { auditedBlobs[f] = v; return Task.FromResult(true); });
        db.Setup(d => d.HashGetAllAsync(LegacyTableAudit.BlobsKey, It.IsAny<CommandFlags>()))
            .Returns(() => Task.FromResult(auditedBlobs.Select(b => new HashEntry(b.Key, b.Value)).ToArray()));
        db.Setup(d => d.StringSetAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<Expiration>(), It.IsAny<ValueCondition>(), It.IsAny<CommandFlags>()))
            .Returns<RedisKey, RedisValue, Expiration, ValueCondition, CommandFlags>((k, v, _, _, _) => { redisKeys[k] = v; return Task.FromResult(true); });
        var mock = new Mock<IConnectionMultiplexer>();
        mock.Setup(r => r.GetDatabase(It.IsAny<int>(), It.IsAny<object>())).Returns(db.Object);
        return mock.Object;
    }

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
        => store.Put(ArchivedMinuteBlock.FromRows(product, bucket, rows.ToList()));

    private static IEnumerable<(DateTime, short, double, long)> Key(IEnumerable<AggregatedQuickStatus> rows)
        => rows.OrderBy(r => r.TimeStamp).Select(r => (r.TimeStamp, r.Count, r.BuyPrice, r.BuyVolume)).ToList();

    private LegacyAuditState Marker => LegacyAuditState.Parse(redisKeys.GetValueOrDefault(LegacyTableAudit.CompleteKey));
    private LegacyAuditState State => LegacyAuditState.Parse(redisKeys.GetValueOrDefault(LegacyTableAudit.StateKey));

    // ---- audit ----

    [Test]
    public async Task CompleteArchive_WritesMarkerWithCounts_AndRewritesNothing()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        Archive(Listed, Bucket, Rows(Bucket));
        await NewAudit().Run();
        Assert.That(store.Writes, Is.Empty);
        Assert.That(Marker.IsComplete, Is.True);
        Assert.That(Marker.Completed, Is.EqualTo(DateTime.UtcNow).Within(TimeSpan.FromMinutes(1)));
        Assert.That((Marker.Partitions, Marker.Rows, Marker.AddedRows), Is.EqualTo((1L, 3L, 0L)));
        Assert.That(State, Is.Null, "the progress is gone, a deleted marker starts a full new scan");
    }

    [Test]
    public async Task DelistedProduct_IsFoundInTheTableAndArchived()
    {
        AddLegacy(Delisted, Rows(Bucket).ToArray());
        await NewAudit().Run();
        Assert.That(Key(store.Rows(Delisted, Bucket)), Is.EqualTo(Key(Rows(Bucket))));
        Assert.That((Marker.AddedRows, Marker.RepairedBuckets), Is.EqualTo((3L, 1L)));
        Assert.That(Marker.IsComplete, Is.True);
    }

    [Test]
    public async Task DataBehindALongGap_IsArchived()
    {
        // the sweep stops after 6 empty buckets, these are 20 apart
        AddLegacy(Listed, Rows(Bucket).Concat(Rows(Bucket - 20)).ToArray());
        Archive(Listed, Bucket, Rows(Bucket));
        await NewAudit().Run();
        Assert.That(store.Writes, Is.EqualTo(new[] { Bucket - 20 }));
        Assert.That(Marker.IsComplete, Is.True);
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
        Assert.That((State.OpenRanges, State.NextRange()), Is.EqualTo((1, RangeOf(Listed))), "only the open range is scanned again");
        Assert.That(store.Writes, Is.Empty, "the archived value stays");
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
    public async Task SameTime_WithOtherValues_IsUnresolved_AlsoWhenOneSideHasMoreSamples([Values(12, 60)] short archivedCount, [Values] bool archivedHasBooks)
    {
        Archive(Listed, Bucket, new[] { Row(Time(Bucket), archivedCount, archivedHasBooks) });
        AddLegacy(Listed, Row(Time(Bucket)));
        await NewAudit().Run();
        Assert.That(Marker, Is.Null);
        Assert.That(State.OpenRanges, Is.EqualTo(1));
        Assert.That(store.Writes, Is.Empty);
    }

    /// <summary>Every row of a 5-minute window is history a response can show, so each one has to be in the blob with its own time and price.</summary>
    [Test]
    public async Task NearDuplicates_AreAllArchived_AndNothingArchivedIsLost()
    {
        var archived = new[] { Row(Time(Bucket), count: 30, price: 77), Row(Time(Bucket, 50), price: 88) };
        archived[1].SerialisedBuyOrders = null;
        var legacy = new[] { Row(Time(Bucket).AddSeconds(5), count: 29, price: 76), Row(Time(Bucket).AddSeconds(9), count: 30, books: false, price: 78), Row(Time(Bucket, 1)) };
        Archive(Listed, Bucket, archived);
        AddLegacy(Listed, legacy);
        await NewAudit().Run();
        Assert.That(Key(store.Rows(Listed, Bucket)), Is.EqualTo(Key(archived.Concat(legacy))));
        Assert.That(store.Rows(Listed, Bucket)[^1].SerialisedSellOrders, Is.EqualTo(archived[1].SerialisedSellOrders));
        Assert.That((Marker.AddedRows, Marker.IsComplete), Is.EqualTo((3L, true)));
    }

    [Test]
    public async Task ReadBackWithoutAPreviouslyArchivedRow_FailsTheVerification()
    {
        var onlyArchived = Row(Time(Bucket, 50));
        Archive(Listed, Bucket, new[] { onlyArchived });
        AddLegacy(Listed, Rows(Bucket).ToArray());
        store.OnRead = b => { if (store.Writes.Count > 0) b.BuyPrice[^1]++; };
        await NewAudit().Run();
        Assert.That(Marker, Is.Null);
        Assert.That(State.OpenRanges, Is.EqualTo(1));
    }

    private void ArchiveAsV1(IEnumerable<AggregatedQuickStatus> rows)
    {
        var v1 = ArchivedMinuteBlock.FromRows(Listed, Bucket, rows.ToList());
        v1.FormatVersion = 1;
        v1.SerialisedBuyOrders = v1.SerialisedSellOrders = null;
        v1.ReferenceId = v1.TimestampDeltasMs = null;
        store.Put(v1);
    }

    /// <summary>A v1 row is never taken for a copy of a later one: equal numbers less than a second apart can be two real rows.</summary>
    [Test]
    public async Task ArchivedRow_SurvivesARowWithTheSameNumbersAMomentLater([Values] bool v1, [Values(true, false)] bool books)
    {
        AggregatedQuickStatus Archived() { var row = Row(Time(Bucket), books: false); row.ReferenceId = 0; return row; }
        if (v1)
            ArchiveAsV1(new[] { Archived() });
        else
            Archive(Listed, Bucket, new[] { Archived() });
        AddLegacy(Listed, Archived());
        await NewAudit().Run();
        Assert.That(Marker.IsComplete, Is.True);

        var hot = Row(Time(Bucket).AddMilliseconds(100), books: books);
        var sweep = await ArchiveBlobMerger.MergeAsync(store, Listed, Bucket, new[] { hot }, default);
        Assert.That((sweep.Added, sweep.Conflicts.Count), Is.EqualTo((1, 0)));
        var stored = store.Rows(Listed, Bucket);
        Assert.That(stored.Select(r => (r.TimeStamp, r.ReferenceId)), Is.EqualTo(new[] { (Time(Bucket), 0L), (hot.TimeStamp, 7L) }));
        Assert.That(HistoryArchiveService.MergePerWindow(stored, null).Single().TimeStamp, Is.EqualTo(hot.TimeStamp), "readers show the full row");
    }

    /// <summary>The first row of a v1 blob kept its exact time but not its order books, which is for a person to decide.</summary>
    [Test]
    public async Task V1Blob_KeepsItsRowsNextToTheFullOnes_AndTheFirstOneIsUnresolved()
    {
        List<AggregatedQuickStatus> LegacyRows() => Rows(Bucket).Select((r, i) => { r.TimeStamp = r.TimeStamp.AddMilliseconds(100 * i); return r; }).ToList();
        ArchiveAsV1(LegacyRows());
        AddLegacy(Listed, LegacyRows().ToArray());
        await NewAudit().Run();
        Assert.That(store.Rows(Listed, Bucket).Select(r => r.TimeStamp), Is.EqualTo(
            new[] { Time(Bucket), Time(Bucket, 1), Time(Bucket, 1).AddMilliseconds(100), Time(Bucket, 2), Time(Bucket, 2).AddMilliseconds(200) }));
        Assert.That(Marker, Is.Null);
    }

    [Test]
    public async Task Partition_IsProcessedBucketByBucket()
    {
        AddLegacy(Listed, Rows(Bucket).Concat(Rows(Bucket + 1)).ToArray());
        Assert.That(table, Has.Count.EqualTo(1), "both buckets are in one partition");
        var audit = NewAudit();
        var writesWhenThirdRowOfSecondBucketArrives = -1;
        audit.OnRow = r => { if (r.TimeStamp == Time(Bucket + 1, 2)) writesWhenThirdRowOfSecondBucketArrives = store.Writes.Count; };
        await audit.Run();
        Assert.That(writesWhenThirdRowOfSecondBucketArrives, Is.EqualTo(1));
        Assert.That(store.Writes, Is.EqualTo(new[] { Bucket, Bucket + 1 }));
    }

    // ---- concurrent writers ----

    [Test]
    public async Task StaleWriter_CanNotOverwriteARepair()
    {
        var hot = new[] { Row(Time(Bucket), price: 1) };
        var legacy = new[] { Row(Time(Bucket).AddSeconds(5), price: 2) };
        Archive(Listed, Bucket, new[] { Row(Time(Bucket, 9), price: 3) });
        AddLegacy(Listed, legacy);
        // the sweep of another pod has read the blob; the audit repairs it before that sweep writes
        store.BeforeWrite = async () =>
        {
            store.BeforeWrite = () => Task.CompletedTask;
            await NewAudit().Run();
        };
        var sweep = await ArchiveBlobMerger.MergeAsync(store, Listed, Bucket, hot, default);
        Assert.That(sweep.Added, Is.EqualTo(1));
        Assert.That(Marker.IsComplete, Is.True);
        Assert.That(store.Rows(Listed, Bucket).Select(r => r.BuyPrice), Is.EqualTo(new[] { 1, 2, 3 }));
    }

    [Test]
    public async Task TwoWritersOfANewBlob_BothSucceed()
    {
        store.BeforeWrite = async () =>
        {
            store.BeforeWrite = () => Task.CompletedTask;
            await ArchiveBlobMerger.MergeAsync(store, Listed, Bucket, new[] { Row(Time(Bucket, 1)) }, default);
        };
        await ArchiveBlobMerger.MergeAsync(store, Listed, Bucket, new[] { Row(Time(Bucket)) }, default);
        Assert.That(store.Rows(Listed, Bucket), Has.Count.EqualTo(2));
    }

    [Test]
    public async Task BlobThatKeepsChanging_IsAnError()
    {
        store.BeforeWrite = () => { Archive(Listed, Bucket, new[] { Row(Time(Bucket, 1)) }); return Task.CompletedTask; };
        AddLegacy(Listed, Rows(Bucket).ToArray());
        await NewAudit().Run();
        Assert.That(Marker, Is.Null);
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
        Assert.That((State.OpenRanges, State.NextRange()), Is.EqualTo((1, RangeOf(Listed))));
        Assert.That(store.Rows(Delisted, Bucket), Has.Count.EqualTo(3), "the rest is still audited");

        audit.OnLoad = _ => { };
        audit.Loaded.Clear();
        await audit.Run();
        Assert.That(audit.Loaded.Select(l => l.Product), Is.EqualTo(new[] { Listed }));
        Assert.That((Marker.IsComplete, Marker.Partitions, Marker.Errors), Is.EqualTo((true, 2L, 0L)));
    }

    [Test]
    public async Task ErrorWhileListingOrArchiving_WithholdsMarker()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        store.BeforeWrite = () => throw new InvalidOperationException("R2 unavailable");
        var audit = NewAudit();
        audit.OnList = i => { if (i == 5) throw new InvalidOperationException("timeout"); };
        await audit.Run();
        Assert.That(Marker, Is.Null);
        Assert.That((State.OpenRanges, State.NextRange()), Is.EqualTo((2, 5)));
    }

    [Test]
    public async Task RepeatedErrors_PauseTheAuditUntilTheNextSweep()
    {
        var audit = NewAudit();
        audit.OnList = _ => throw new InvalidOperationException("node down");
        await audit.Run();
        Assert.That(audit.Listed, Has.Count.EqualTo(3));
        Assert.That((State.FailedRanges.Count, State.OpenRanges, State.NextRange()), Is.EqualTo((3, LegacyTableAudit.RangeCount, 3)));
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
        Assert.That((Marker.IsComplete, Marker.Partitions, Marker.Rows), Is.EqualTo((true, 2L, 6L)), "counts of the first run are kept");
    }

    [Test]
    public async Task OtherTableOrArchive_StartsOver()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        await NewAudit().Run();
        foreach (var change in new Action[] { () => session.LegacyId = Guid.NewGuid(), () => store.Location = "r2/other/prefix/" })
        {
            change();
            var audit = NewAudit();
            await audit.Run();
            Assert.That(audit.Listed, Has.Count.EqualTo(LegacyTableAudit.RangeCount));
            Assert.That((Marker.TableId, Marker.ArchiveLocation), Is.EqualTo((session.LegacyId, store.Location)));
        }

    }

    [Test]
    public async Task ProgressOfAnotherTable_IsNotContinued()
    {
        var audit = NewAudit();
        audit.OnList = i => { if (i >= 500) throw new InvalidOperationException("node down"); };
        await audit.Run();
        Assert.That(State.CleanRanges, Has.Count.EqualTo(500));
        session.LegacyId = Guid.NewGuid();
        var next = NewAudit();
        await next.Run();
        Assert.That(next.Listed[0], Is.Zero);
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

    private LegacyAuditState Proof()
    {
        var proof = LegacyAuditState.Start(new LegacyAuditTarget(session.LegacyId, store.Location, 30));
        proof.CleanRanges.AddRange(Enumerable.Range(0, LegacyTableAudit.RangeCount));
        (proof.Completed, proof.Partitions, proof.Rows, proof.Blobs) = (DateTime.UtcNow.AddHours(-3), 1, 1, 1);
        Archive(Listed, Bucket, Rows(Bucket));
        auditedBlobs.Clear();
        auditedBlobs[$"{Listed}:{Bucket}"] = store.ReadETagAsync(Listed, Bucket).Result;
        proof.BlobVersionDigest = LegacyTableAudit.Digest(auditedBlobs.Select(b => new HashEntry(b.Key, b.Value)).ToArray());
        return proof;
    }

    private async Task<bool> GateDrops(string marker)
    {
        redisKeys[SweepCompleteKey] = "2026-10-24T00:00:00Z";
        redisKeys[LegacyTableAudit.CompleteKey] = marker;
        redisKeys.Remove("bazaar_archive:legacy_dropped", out _);
        session.Tables.Add("quickstatusmin");
        await NewArchive(NewBazaar()).MaybeDropLegacyTableAsync(default);
        return !session.Tables.Contains("quickstatusmin");
    }

    [Test]
    public async Task Gate_RefusesWithoutAudit_AndLegacyReadsKeepWorking()
    {
        redisKeys[SweepCompleteKey] = "2026-10-24T00:00:00Z";
        var bazaar = NewBazaar(("HISTORY_ARCHIVE:DROP_LEGACY_TABLE", "true"));
        await NewArchive(bazaar).MaybeDropLegacyTableAsync(default);
        Assert.That(session.Tables, Does.Contain("quickstatusmin"));

        await bazaar.LoadLegacyMinuteRowsAsync(Listed, Time(Bucket), Time(Bucket, 1));
        var afterFirst = session.LegacyReads;
        Assert.That(afterFirst, Is.GreaterThan(0));
        await bazaar.GetStatus(Listed, Time(Bucket), Time(Bucket, 24), 10);
        Assert.That(session.LegacyReads, Is.GreaterThan(afterFirst));
    }

    [Test]
    public async Task Gate_RefusesAuditsThatAreNoProof()
    {
        Assert.That(await GateDrops(Proof().Serialise()), Is.True, "the unchanged marker is accepted");
        foreach (var spoil in new Action<LegacyAuditState>[]
        {
            s => s.Completed = null, s => s.Completed = DateTime.UtcNow - S3BlobHistoryStore.MaxCacheAge, s => s.Completed = DateTime.UtcNow.AddDays(1), s => s.Unresolved = 1, s => s.Errors = 1, s => s.FailedRanges.Add(1), s => s.Partitions = 0, s => s.Rows = 0, s => s.Blobs = 0, s => s.Blobs = 2,
            s => s.CleanRanges.Remove(77), s => s.CleanRanges[77] = 78, s => s.RangeCount = 1023,
            s => s.RetentionHotDays++, s => s.TableId = Guid.NewGuid(), s => s.ArchiveLocation = "r2/other/prefix/", s => s.Version++,
        })
        {
            var marker = Proof();
            spoil(marker);
            Assert.That(await GateDrops(marker.Serialise()), Is.False, marker.Serialise());
        }
        Assert.That(await GateDrops("2026-12-22"), Is.False);
    }

    /// <summary>An instance with an image from before the merge rules writes without conditions and can take audited rows out of a blob.</summary>
    [Test]
    public async Task Gate_RefusesWhenAnAuditedBlobWasChanged_UntilItIsAuditedAgain()
    {
        AddLegacy(Listed, Rows(Bucket).Concat(Rows(Bucket + 1)).ToArray());
        AddLegacy(Delisted, Rows(Bucket).ToArray());
        await NewAudit().Run();
        Assert.That(Marker.Blobs, Is.EqualTo(3));
        string Aged() { var marker = Marker; marker.Completed = DateTime.UtcNow.AddHours(-3); return marker.Serialise(); }

        Archive(Listed, Bucket + 1, Rows(Bucket + 1).Take(2));
        Assert.That(await GateDrops(Aged()), Is.False);

        redisKeys.TryRemove(LegacyTableAudit.CompleteKey, out _);
        await NewAudit().Run();
        Assert.That((Marker.AddedRows, Marker.Blobs), Is.EqualTo((1L, 3L)));
        store.VersionsUnreadable = true;
        Assert.That(await GateDrops(Aged()), Is.False, "a failed check is no proof");
        store.VersionsUnreadable = false;
        auditedBlobs.TryRemove($"{Delisted}:{Bucket}", out var version);
        Assert.That(await GateDrops(Aged()), Is.False, "a blob without recorded version");
        auditedBlobs[$"{Delisted}:{Bucket}"] = version;
        Assert.That(await GateDrops(Aged()), Is.True);
    }

    [Test]
    public async Task Gate_RefusesEqualSizedReplacementManifest()
    {
        var proof = Proof();
        Archive(Listed, Bucket, Rows(Bucket).Take(1));
        auditedBlobs[$"{Listed}:{Bucket}"] = await store.ReadETagAsync(Listed, Bucket);
        Assert.That(await GateDrops(proof.Serialise()), Is.False);
    }

    [Test]
    public async Task Gate_RefusesProofInvalidatedDuringBlobVerification()
    {
        var proof = Proof();
        store.OnVersionRead = () => redisKeys.TryRemove(LegacyTableAudit.CompleteKey, out _);
        Assert.That(await GateDrops(proof.Serialise()), Is.False);
    }

    [Test]
    public async Task Gate_RefusesTableRecreatedDuringBlobVerification()
    {
        var proof = Proof();
        store.OnVersionRead = () => session.LegacyId = Guid.NewGuid();
        Assert.That(await GateDrops(proof.Serialise()), Is.False);
    }

    [Test]
    public async Task Restart_InvalidatesPreviousProofBeforeScanning()
    {
        redisKeys[LegacyTableAudit.CompleteKey] = Proof().Serialise();
        session.LegacyId = Guid.NewGuid();
        await NewAudit().RunAsync(DateTime.UtcNow, default);
        Assert.That(Marker, Is.Null);
        Assert.That(auditedBlobs, Is.Empty);
    }

    [Test]
    public async Task RecentlyClosedBucket_WithholdsCompletionWhileItsRowsAreHot()
    {
        var recentlyClosed = ArchivedMinuteBlock.GetBucketId(DateTime.UtcNow) - 1;
        var row = Row(ArchivedMinuteBlock.BucketEnd(recentlyClosed).AddTicks(-1));
        AddLegacy(Listed, row);
        Archive(Listed, recentlyClosed, new[] { row });
        await NewAudit().Run();
        Assert.That(Marker, Is.Null);
        Assert.That(State.OpenRanges, Is.EqualTo(1));
    }

    [Test]
    public async Task BlobVersionsLostBetweenCheckpointAndResume_WithholdTheMarker_AndStartOver()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        AddLegacy(Delisted, Rows(Bucket).ToArray());
        using var shutdown = new CancellationTokenSource();
        var first = NewAudit();
        first.OnList = i => { if (i == 500) { shutdown.Cancel(); shutdown.Token.ThrowIfCancellationRequested(); } };
        Assert.CatchAsync<OperationCanceledException>(() => first.Run(shutdown.Token));
        Assert.That(State.Blobs, Is.EqualTo(1));

        auditedBlobs.Clear();
        await NewAudit().Run();
        Assert.That(auditedBlobs, Has.Count.EqualTo(1), "only the blob of the second half");
        Assert.That((Marker, State), Is.EqualTo(((LegacyAuditState)null, (LegacyAuditState)null)));

        var again = NewAudit();
        await again.Run();
        Assert.That(again.Listed, Has.Count.EqualTo(LegacyTableAudit.RangeCount));
        Assert.That((Marker.IsComplete, Marker.Blobs), Is.EqualTo((true, 2L)));
    }

    [Test]
    public async Task RescannedRange_CountsItsBlobsOnce()
    {
        AddLegacy(Listed, Rows(Bucket).Concat(Rows(Bucket + 1)).ToArray());
        var failing = NewAudit();
        failing.OnRow = r => { if (r.TimeStamp == Time(Bucket + 1, 2)) throw new TimeoutException(); };
        await failing.Run();
        Assert.That((auditedBlobs.Count, State.Blobs), Is.EqualTo((1, 0L)), "the first blob was recorded, its range is still open");
        await NewAudit().Run();
        Assert.That((Marker.IsComplete, Marker.Blobs, auditedBlobs.Count), Is.EqualTo((true, 2L, 2)));
    }

    [Test]
    public async Task NewAudit_ForgetsTheBlobsOfTheLastOne()
    {
        AddLegacy(Listed, Rows(Bucket).ToArray());
        auditedBlobs["GONE:3"] = "v0";
        await NewAudit().Run();
        Assert.That(auditedBlobs.Keys, Is.EqualTo(new[] { $"{Listed}:{Bucket}" }));
    }

    [Test]
    public async Task Gate_RefusesMarkersWithMissingOrUnknownFields()
    {
        var complete = Newtonsoft.Json.Linq.JObject.Parse(Proof().Serialise());
        foreach (var property in complete.Properties().Select(p => p.Name).ToList())
        {
            var partial = (Newtonsoft.Json.Linq.JObject)complete.DeepClone();
            partial.Remove(property);
            Assert.That(await GateDrops(partial.ToString()), Is.False, "without " + property);
        }
        complete["Superseded"] = 3;
        Assert.That(await GateDrops(complete.ToString()), Is.False, "with an unknown field");
    }

    [Test]
    public async Task Gate_RefusesWithoutACompleteSweep_OrWhenTheTableIdIsUnknown()
    {
        redisKeys[LegacyTableAudit.CompleteKey] = Proof().Serialise();
        await NewArchive(NewBazaar()).MaybeDropLegacyTableAsync(default);
        Assert.That(session.Tables, Does.Contain("quickstatusmin"));
        session.SchemaQueryFails = true;
        Assert.That(await GateDrops(Proof().Serialise()), Is.False);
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

    /// <summary>During a rolling update another pod has already seen the table when it is dropped.</summary>
    [Test]
    public async Task OtherInstance_NoticesTheDropOnEveryPath()
    {
        Archive(Listed, Bucket, Rows(Bucket));
        foreach (var path in LegacyPaths())
        {
            session.Tables.Add("quickstatusmin");
            var other = NewBazaar();
            await path(other);
            Assert.That(await other.HasLegacyMinuteTableAsync(), Is.True);
            Assert.That(await GateDrops(Proof().Serialise()), Is.True);

            await path(other);
            Assert.That(await other.HasLegacyMinuteTableAsync(), Is.False, "the cached answer was corrected");
            var reads = session.LegacyReads;
            await path(other);
            Assert.That(session.LegacyReads, Is.EqualTo(reads));
            Assert.That(await other.GetStatus(Listed, Time(Bucket).AddHours(-1), Time(Bucket, 24), 10), Has.Exactly(3).Items, "the archive still answers");
        }
    }

    [Test]
    public void OtherErrorsOfTheLegacyTable_AreNotHidden()
    {
        var bazaar = NewBazaar();
        Assert.DoesNotThrowAsync(() => bazaar.LoadLegacyMinuteRowsAsync(Listed, Time(Bucket), Time(Bucket, 1)));
        session.LegacyReadFails = true;
        Assert.CatchAsync<DriverException>(() => bazaar.LoadLegacyMinuteRowsAsync(Listed, Time(Bucket), Time(Bucket, 1)));
        Assert.CatchAsync<DriverException>(() => bazaar.GetStatus(Listed, Time(Bucket), Time(Bucket, 24), 10));
    }

    [Test]
    public async Task Reader_ShowsNearDuplicatesOfABlob_OnlyWhereTheLimitLeavesRoom()
    {
        // today the blob answers with one row per window and the legacy table fills up with the rest
        Archive(Listed, Bucket, Rows(Bucket).Concat(Rows(Bucket).Select(r => { r.TimeStamp = r.TimeStamp.AddSeconds(7); r.Count = 12; return r; })));
        var bazaar = NewBazaar();
        var limited = await bazaar.GetStatus(Listed, Time(Bucket).AddHours(-1), Time(Bucket, 24), 3);
        var all = await bazaar.GetStatus(Listed, Time(Bucket).AddHours(-1), Time(Bucket, 24), 100);
        Assert.That(limited.Select(r => r.TimeStamp), Is.EqualTo(new[] { Time(Bucket, 2), Time(Bucket, 1), Time(Bucket) }));
        Assert.That(all, Has.Exactly(6).Items);
        Assert.That(all.Select(r => r.TimeStamp), Is.Ordered.Descending);
    }

    [Test]
    public async Task Reader_RangeEdgeInsideAWindow_DoesNotChangeWhichRowsAreShown()
    {
        var partial = Row(Time(Bucket, 1), 12);
        var best = Row(Time(Bucket, 1).AddSeconds(7));
        Archive(Listed, Bucket, new[] { Row(Time(Bucket)), partial, best });
        var shown = await NewBazaar().GetStatus(Listed, Time(Bucket).AddHours(-1), partial.TimeStamp.AddSeconds(3), 1);
        Assert.That(shown.Single().TimeStamp, Is.EqualTo(Time(Bucket)));
    }

    private IEnumerable<Func<BazaarService, Task>> LegacyPaths() => new Func<BazaarService, Task>[]
    {
        b => b.AggregateHours(session.Object, DateTime.UtcNow.AddHours(-6), Listed),
        b => b.LoadLegacyMinuteRowsAsync(Listed, Time(Bucket), Time(Bucket, 1)),
        b => b.GetStatus(Listed, Time(Bucket), Time(Bucket, 24), 10),
        async b => { await foreach (var _ in b.StreamDepthSnapshots(Listed, Time(Bucket), Time(Bucket, 24))) { } },
    };

    private async Task UseEveryLegacyPath(BazaarService bazaar)
    {
        foreach (var path in LegacyPaths())
            await path(bazaar);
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
        Assert.That(session.LegacyReads, Is.GreaterThan(0));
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
