using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Cassandra;
using Coflnet.Sky.SkyBazaar.Models;
using MessagePack;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using NUnit.Framework;
using StackExchange.Redis;

namespace Coflnet.Sky.SkyAuctionTracker.Services;

[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public class LegacyTableAuditTests
{
    private const string Listed = "LISTED";
    private const string Delisted = "DELISTED:1";
    private const int Bucket = 40;
    private const int ListedRange = 100;
    private const string SweepComplete = "bazaar_archive:v2:sweep_complete";

    private readonly ConcurrentDictionary<string, string> strings = new() { [SweepComplete] = "2026-10-24T00:00:00Z" };
    private readonly ConcurrentDictionary<string, string> hash = new();
    private readonly MemoryStore store = new();
    private readonly FakeTable table = new();
    private readonly IConnectionMultiplexer redis;
    private int hotDays = 30;

    public LegacyTableAuditTests() => redis = MakeRedis();

    /// <summary>Like S3 it refuses a write that is not based on the stored version.</summary>
    private sealed class MemoryStore : IBlobHistoryStore
    {
        private readonly ConcurrentDictionary<string, (string ETag, byte[] Bytes)> blobs = new();
        private int version;
        public Action BeforeWrite, OnReadETag = () => { };
        public bool LosesRows;

        public bool IsEnabled => true;
        public string Location { get; set; } = "r2/bazaar";

        public void Put(ArchivedMinuteBlock block)
            => blobs[block.ProductId + block.BucketId] = ($"v{++version}", MessagePackSerializer.Serialize(block));

        public Task<bool> WriteBlobAsync(ArchivedMinuteBlock block, CancellationToken ct = default)
        {
            var hook = BeforeWrite;
            BeforeWrite = null;
            hook?.Invoke();
            if (blobs.GetValueOrDefault(block.ProductId + block.BucketId).ETag != block.ETag)
                return Task.FromResult(false);
            Put(LosesRows ? ArchivedMinuteBlock.FromRows(block.ProductId, block.BucketId, block.ToRows().Skip(1).ToList()) : block);
            return Task.FromResult(true);
        }

        public Task<ArchivedMinuteBlock> ReadBlobUncachedAsync(string product, int bucket, CancellationToken ct = default)
        {
            var (etag, bytes) = blobs.GetValueOrDefault(product + bucket);
            var block = bytes == null ? null : MessagePackSerializer.Deserialize<ArchivedMinuteBlock>(bytes);
            if (block != null)
                block.ETag = etag;
            return Task.FromResult(block);
        }

        public Task<ArchivedMinuteBlock> ReadBlobAsync(string product, int bucket, CancellationToken ct = default)
            => ReadBlobUncachedAsync(product, bucket, ct);

        public Task<string> ReadETagAsync(string product, int bucket, CancellationToken ct = default)
        {
            OnReadETag();
            return Task.FromResult(blobs.GetValueOrDefault(product + bucket).ETag);
        }
    }

    /// <summary>The legacy table: its rows for the audit and a session that fails like the driver once the table is gone.</summary>
    private sealed class FakeTable
    {
        private sealed class Query(string cql) : BoundStatement { public readonly string Cql = cql; }

        private static readonly ICluster cluster = Cluster.Builder().AddContactPoint("127.0.0.1").Build();
        public readonly List<(long Token, SplitAggregatedQuickStatus Row)> Rows = new();
        public readonly List<int> Scans = new();
        public readonly List<ConsistencyLevel?> Reads = new();
        public readonly ISession Session;
        public Guid? Id = Guid.NewGuid();
        public Func<int, bool> Fails = _ => false;
        public bool TimesOut;

        public FakeTable()
        {
            var mock = new Mock<ISession>();
            mock.SetupGet(s => s.BinaryProtocolVersion).Returns(4);
            mock.SetupGet(s => s.Cluster).Returns(cluster); // LINQ reads its options here, it is never connected
            mock.Setup(s => s.PrepareAsync(It.IsAny<string>()))
                .ReturnsAsync((string cql) => Mock.Of<PreparedStatement>(p => p.Bind(It.IsAny<object[]>()) == new Query(cql)));
            mock.Setup(s => s.ExecuteAsync(It.IsAny<IStatement>())).Returns<IStatement>(Execute);
            mock.Setup(s => s.ExecuteAsync(It.IsAny<IStatement>(), It.IsAny<string>())).Returns<IStatement, string>((s, _) => Execute(s));
            Session = mock.Object;
        }

        private async Task<RowSet> Execute(IStatement statement)
        {
            await Task.Yield();
            var cql = (statement as Query)?.Cql ?? ((SimpleStatement)statement).QueryString;
            if (cql.StartsWith("DROP TABLE"))
                Id = null;
            if (!(cql.Replace("\"", "") + " ").Contains("FROM QuickStatusMin ", StringComparison.OrdinalIgnoreCase))
                return new RowSet();
            Reads.Add(statement.ConsistencyLevel);
            if (TimesOut)
                throw new OperationTimedOutException(new System.Net.IPEndPoint(0, 0), 1);
            if (Id == null)
                throw new InvalidQueryException("unconfigured table quickstatusmin");
            return new RowSet();
        }

        public IEnumerable<SplitAggregatedQuickStatus> Select(object[] values)
        {
            if (values[0] is not long start)
                return Rows.Select(r => r.Row).Where(r => values.SequenceEqual(new object[] { r.ProductId, r.QuaterId })).OrderBy(r => r.TimeStamp);
            var range = (int)(((Int128)start - long.MinValue) >> 54);
            Scans.Add(range);
            if (Fails(range))
                throw new TimeoutException("range " + range);
            return Rows.Where(r => r.Token >= start && r.Token <= (long)values[1]).Select(r => r.Row).DistinctBy(r => (r.ProductId, r.QuaterId));
        }
    }

    private sealed class FakeBazaar(FakeTable table, IBlobHistoryStore store, IConfiguration config)
        : BazaarService(config, NullLogger<BazaarService>.Instance, table.Session, store)
    {
        internal override Task<Guid?> GetLegacyTableIdAsync() => Task.FromResult(table.Id);

        internal override IAsyncEnumerable<SplitAggregatedQuickStatus> ReadLegacyForAuditAsync(string columns, string where, CancellationToken ct, params object[] values)
            => table.Select(values).ToAsyncEnumerable();
    }

    private IConnectionMultiplexer MakeRedis()
    {
        const string key = LegacyTableAudit.Key;
        var db = new Mock<IDatabase>();
        db.Setup(d => d.KeyExistsAsync(It.IsAny<RedisKey>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync((RedisKey k, CommandFlags _) => strings.ContainsKey(k));
        db.Setup(d => d.StringSetAsync(It.IsAny<RedisKey>(), It.IsAny<RedisValue>(), It.IsAny<Expiration>(), It.IsAny<ValueCondition>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync((RedisKey k, RedisValue v, Expiration _, ValueCondition _, CommandFlags _) => strings.TryAdd(k, v));
        db.Setup(d => d.KeyDeleteAsync(key, It.IsAny<CommandFlags>())).Callback(() => hash.Clear()).ReturnsAsync(true);
        db.Setup(d => d.HashExistsAsync(key, It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync((RedisKey _, RedisValue f, CommandFlags _) => hash.ContainsKey(f));
        db.Setup(d => d.HashGetAsync(key, It.IsAny<RedisValue>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync((RedisKey _, RedisValue f, CommandFlags _) => hash.GetValueOrDefault(f));
        db.Setup(d => d.HashSetAsync(key, It.IsAny<RedisValue>(), It.IsAny<RedisValue>(), It.IsAny<When>(), It.IsAny<CommandFlags>()))
            .ReturnsAsync((RedisKey _, RedisValue f, RedisValue v, When _, CommandFlags _) => (hash[f] = v) != null);
        db.Setup(d => d.HashGetAllAsync(key, It.IsAny<CommandFlags>()))
            .ReturnsAsync(() => hash.Select(e => new HashEntry(e.Key, e.Value)).ToArray());
        return Mock.Of<IConnectionMultiplexer>(r => r.GetDatabase(It.IsAny<int>(), It.IsAny<object>()) == db.Object);
    }

    private static IConfiguration Config(params (string Key, string Value)[] values)
        => new ConfigurationBuilder().AddInMemoryCollection(values.ToDictionary(v => "HISTORY_ARCHIVE:" + v.Key, v => v.Value)).Build();

    private FakeBazaar NewBazaar() => new(table, store, Config(("RETENTION_HOT_DAYS", hotDays.ToString())));

    /// <summary>A new process each time; without a time limit it visits every open range.</summary>
    private Task Audit(DateTime? until = null, string enabled = "true")
    {
        var config = Config(("LEGACY_AUDIT_ENABLED", enabled), ("LEGACY_AUDIT_PARTITION_PAUSE_MS", "0"));
        return new LegacyTableAudit(NewBazaar(), store, redis, config, NullLogger.Instance).RunAsync(until ?? DateTime.MaxValue, default);
    }

    private async Task<bool> GateDrops(string enabled = "true")
    {
        var config = Config(("DROP_LEGACY_TABLE", enabled));
        var archive = new HistoryArchiveService(NewBazaar(), store, redis, config, NullLogger<HistoryArchiveService>.Instance);
        await archive.MaybeDropLegacyTableAsync(default);
        return table.Id == null;
    }

    private bool Completed => hash.ContainsKey(LegacyTableAudit.CompletedField);

    private static AggregatedQuickStatus Row(DateTime time, short count = 30) => new()
    {
        TimeStamp = time, Count = count, BuyPrice = 10, SellPrice = 9, MaxBuy = 10, MinSell = 1, ReferenceId = 7,
        BuyOrders = new[] { new BuyOrder { Amount = 3, PricePerUnit = 10 } },
        SellOrders = new[] { new SellOrder { Amount = 2, PricePerUnit = 9 } },
    };

    private static DateTime Time(int minutes, int seconds = 0) => ArchivedMinuteBlock.BucketStart(Bucket).AddDays(1).AddMinutes(minutes).AddSeconds(seconds);

    private void AddLegacy(string product, long token, params AggregatedQuickStatus[] rows)
        => table.Rows.AddRange(rows.Select(r => (token, new SplitAggregatedQuickStatus(r) { ProductId = product })));

    private void Archive(string product, params AggregatedQuickStatus[] rows) => store.Put(ArchivedMinuteBlock.FromRows(product, Bucket, rows));

    private IEnumerable<DateTime> ArchivedTimes(string product)
        => store.ReadBlobUncachedAsync(product, Bucket).Result.ToRows().Select(r => r.TimeStamp);

    /// <summary>Two products at the first and last token of their ranges, only one of them has a blob already.</summary>
    private void AddTwoProducts()
    {
        AddLegacy(Listed, LegacyTableAudit.TokenRange(ListedRange).Start, Row(Time(0)), Row(Time(5)));
        AddLegacy(Delisted, LegacyTableAudit.TokenRange(1023).End, Row(Time(0)));
        Archive(Listed, Row(Time(0)));
    }

    private async Task AddProof(double hoursOld = 3)
    {
        AddTwoProducts();
        await Audit();
        Assert.That(Completed, Is.True);
        hash[LegacyTableAudit.CompletedField] = DateTime.UtcNow.AddHours(-hoursOld).ToString("O");
    }

    [Test]
    public async Task MissingRowsAreAdded_AndArchivedRowsStay()
    {
        AddTwoProducts();
        AddLegacy(Listed, LegacyTableAudit.TokenRange(ListedRange).Start, Row(Time(5, 7), 12));
        Archive(Listed, Row(Time(0)), Row(Time(10)));
        await Audit();
        Assert.That(ArchivedTimes(Listed), Is.EqualTo(new[] { Time(0), Time(5), Time(5, 7), Time(10) }));
        Assert.That(ArchivedTimes(Delisted), Is.EqualTo(new[] { Time(0) }));
        Assert.That(Completed, Is.True);
    }

    [TestCase("price")]
    [TestCase("samples")]
    [TestCase("order book byte")]
    public async Task OtherValuesForTheSameTime_AreUnresolved_AndNotOverwritten(string difference)
    {
        AddTwoProducts();
        var archived = Row(Time(0));
        if (difference == "price")
            archived.BuyPrice += 0.1;
        else if (difference == "samples")
            archived.Count--;
        else
            archived.SerialisedBuyOrders[^1] ^= 1;
        Archive(Listed, archived, Row(Time(5)));
        var version = await store.ReadETagAsync(Listed, Bucket);
        await Audit();
        Assert.That(await store.ReadETagAsync(Listed, Bucket), Is.EqualTo(version));
        Assert.That(hash.Keys, Does.Not.Contain(ListedRange.ToString()).And.Contain("1023"));
        Assert.That(Completed, Is.False);
    }

    [Test]
    public async Task StaleWriter_MergesAgain_InsteadOfOverwriting([Values] bool blobExists)
    {
        AddLegacy(Listed, 0, Row(Time(0)));
        if (blobExists)
            Archive(Listed, Row(Time(10)));
        store.BeforeWrite = () => Archive(Listed, Row(Time(10)), Row(Time(15)));
        await Audit();
        Assert.That(ArchivedTimes(Listed), Is.EqualTo(new[] { Time(0), Time(10), Time(15) }));
        Assert.That(Completed, Is.True);
    }

    [Test]
    public async Task WrongReadBack_IsNotAccepted()
    {
        AddTwoProducts();
        store.LosesRows = true;
        await Audit();
        Assert.That(hash.Keys, Does.Not.Contain(ListedRange.ToString()));
        Assert.That(Completed, Is.False);
        store.LosesRows = false;
        await Audit();
        Assert.That(ArchivedTimes(Listed), Is.EqualTo(new[] { Time(0), Time(5) }));
        Assert.That(Completed, Is.True);
    }

    [Test]
    public void TokenRanges_CoverTheRingWithoutGapOrOverlap()
    {
        var ranges = Enumerable.Range(0, LegacyTableAudit.RangeCount).Select(LegacyTableAudit.TokenRange).ToList();
        Assert.That(ranges[0].Start, Is.EqualTo(long.MinValue));
        Assert.That(ranges[^1].End, Is.EqualTo(long.MaxValue));
        Assert.That(ranges.Skip(1).Select(r => r.Start), Is.EqualTo(ranges.SkipLast(1).Select(r => r.End + 1)));
        Assert.That(ranges.All(r => r.Start < r.End), Is.True);
    }

    [Test]
    public async Task Restart_ContinuesWithTheOpenRanges()
    {
        AddTwoProducts();
        await Audit(DateTime.MinValue);
        await Audit(DateTime.MinValue);
        Assert.That(table.Scans, Is.EqualTo(new[] { 0, 1 }));
        Assert.That(Completed, Is.False);
        await Audit();
        await Audit();
        Assert.That(table.Scans, Is.EqualTo(Enumerable.Range(0, LegacyTableAudit.RangeCount)));
        Assert.That(Completed, Is.True);
    }

    [Test]
    public async Task FailedRange_IsScannedAgain_BeforeTheAuditCompletes()
    {
        AddTwoProducts();
        table.Fails = _ => true;
        await Audit();
        Assert.That(table.Scans, Has.Count.EqualTo(3), "errors in a row pause the audit");
        table.Fails = range => range == ListedRange;
        await Audit();
        Assert.That(Completed, Is.False);
        table.Scans.Clear();
        table.Fails = _ => false;
        await Audit();
        Assert.That(table.Scans, Is.EqualTo(new[] { ListedRange }));
        Assert.That(Completed, Is.True);
    }

    [Test]
    public async Task OpenBucketAndHotRows_WithholdCompletion([Values] bool bucketIsClosed)
    {
        var bucket = ArchivedMinuteBlock.GetBucketId(DateTime.UtcNow);
        var time = bucketIsClosed ? ArchivedMinuteBlock.BucketStart(bucket).AddMinutes(-1) : ArchivedMinuteBlock.BucketStart(bucket);
        AddTwoProducts();
        AddLegacy("RECENT", 0, Row(time));
        hotDays = bucketIsClosed ? 30 : 1;
        await Audit();
        Assert.That(hash, Has.Count.EqualTo(LegacyTableAudit.RangeCount), "the target and all other ranges");
        Assert.That(Completed, Is.False);
    }

    [Test]
    public async Task Gate_DropsWithAValidProof_OnlyIfEnabled()
    {
        await AddProof();
        Assert.That(await GateDrops(enabled: null), Is.False);
        Assert.That(await GateDrops(), Is.True);
        Assert.That(strings, Contains.Key("bazaar_archive:legacy_dropped"));
    }

    private static TestCaseData Spoiled(string name, Action<LegacyTableAuditTests> spoil) => new TestCaseData(spoil).SetArgDisplayNames(name);

    private static IEnumerable<TestCaseData> SpoiledProofs()
    {
        yield return Spoiled("no complete sweep", t => t.strings.Clear());
        yield return Spoiled("no audit", t => t.hash.Clear());
        yield return Spoiled("not completed", t => t.hash.Remove(LegacyTableAudit.CompletedField, out _));
        yield return Spoiled("too young", t => t.hash[LegacyTableAudit.CompletedField] = DateTime.UtcNow.AddMinutes(-119).ToString("O"));
        yield return Spoiled("missing range", t => t.hash.Remove("5", out _));
        yield return Spoiled("range of another table", t => t.hash["5"] = t.hash["5"].Replace(t.table.Id.ToString(), Guid.NewGuid().ToString()));
        yield return Spoiled("other table", t => t.table.Id = Guid.NewGuid());
        yield return Spoiled("other location", t => t.store.Location = "r2/other");
        yield return Spoiled("other retention", t => t.hotDays = 31);
        yield return Spoiled("changed blob", t => t.Archive(Listed, Row(Time(0)), Row(Time(5))));
        yield return Spoiled("other audit during the check", t => t.store.OnReadETag = () => t.hash[LegacyTableAudit.TargetField] = "new");
        yield return Spoiled("completed again during the check", t => t.store.OnReadETag = () => t.hash[LegacyTableAudit.CompletedField] = "new");
        yield return Spoiled("table recreated during the check", t => t.store.OnReadETag = () => t.table.Id = Guid.NewGuid());
    }

    [TestCaseSource(nameof(SpoiledProofs))]
    public async Task Gate_Refuses(Action<LegacyTableAuditTests> spoil)
    {
        await AddProof();
        spoil(this);
        Assert.That(await GateDrops(), Is.False);
    }

    [Test]
    public async Task NewAudit_DeletesTheOldProof()
    {
        await AddProof();
        table.Id = Guid.NewGuid();
        await Audit(DateTime.MinValue);
        Assert.That(hash.Keys, Is.EquivalentTo(new[] { LegacyTableAudit.TargetField, "0" }));
        Assert.That(hash[LegacyTableAudit.TargetField], Does.Contain(table.Id.ToString()));
    }

    private Task Read(BazaarService bazaar, string reader) => reader switch
    {
        "hours" => bazaar.AggregateHours(table.Session, DateTime.UtcNow.AddHours(-6), Listed),
        "rows" => bazaar.LoadLegacyMinuteRowsAsync(Listed, Time(0), Time(5)),
        "status" => bazaar.GetStatus(Listed, Time(-5), Time(60), 10),
        _ => bazaar.StreamDepthSnapshots(Listed, Time(0), Time(60)).ToListAsync().AsTask(),
    };

    [Test]
    public async Task Readers_NoticeADropByAnotherProcess_ButPassOtherErrors([Values("hours", "rows", "status", "depth")] string reader)
    {
        Archive(Listed, Row(Time(0)));
        var bazaar = NewBazaar();
        await Read(bazaar, reader);
        table.TimesOut = true;
        Assert.CatchAsync<DriverException>(() => Read(bazaar, reader));
        Assert.That(bazaar.LegacyMinuteTableDropped, Is.False);

        (table.TimesOut, table.Id) = (false, null);
        await Read(bazaar, reader);
        Assert.That(bazaar.LegacyMinuteTableDropped, Is.True);
        var reads = table.Reads.Count;
        await Read(bazaar, reader);
        Assert.That(table.Reads, Has.Count.EqualTo(reads), "a dropped table is not asked again");
        Assert.That(await bazaar.GetStatus(Listed, Time(-5), Time(60), 10), Has.Exactly(1).Items, "the archive still answers");
    }

    [Test]
    public async Task Audit_IsOffByDefault()
    {
        AddTwoProducts();
        await Audit(enabled: null);
        Assert.That(table.Scans, Is.Empty);
        Assert.That(hash, Is.Empty);
    }

    [Test]
    public async Task AuditReads_AskAllReplicas()
    {
        var bazaar = new BazaarService(Config(), NullLogger<BazaarService>.Instance, table.Session);
        await bazaar.ReadLegacyForAuditAsync("*", "ProductId = ?", default, Listed).ToListAsync();
        Assert.That(table.Reads, Is.EqualTo(new[] { ConsistencyLevel.All }));
    }

    [Test]
    public async Task Status_FillsUpWithNearDuplicates_OnlyWhereTheLimitLeavesRoom()
    {
        Archive(Listed, Row(Time(0)), Row(Time(0, 7), 12), Row(Time(5)), Row(Time(5, 7), 12));
        var limited = await NewBazaar().GetStatus(Listed, Time(-5), Time(60), 2);
        var all = await NewBazaar().GetStatus(Listed, Time(-5), Time(60), 100);
        Assert.That(limited.Select(r => r.TimeStamp), Is.EqualTo(new[] { Time(5), Time(0) }));
        Assert.That(all.Select(r => r.TimeStamp), Is.EqualTo(new[] { Time(5, 7), Time(5), Time(0, 7), Time(0) }));
    }
}
