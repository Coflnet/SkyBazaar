## Bazaar History manager
This service stores the historic prices of all items on bazaar in cassandra.

It also owns Bazaar order matching and fill state. See [Bazaar order updates](ORDER_UPDATES.md)
for the direct SkyApi price path, offline tracking, seven-day order expiry, API/HUD snapshots,
and offline alerts, including shared Redis persistence, restart behavior and compatibility.

## Deploying
This project should be deployed within a container. 
### Configuration
There are currently no configuration options.
`CASSANDRA:HOSTS` can be a comma seperated list of ip/dns names

## Research exports (internal, read-only)

- `GET api/Bazaar/{itemId}/depth/export?start&end&levels=10` streams `depth-compact-v1`
  (`{"schema","fields","rows":[[ts,bid,ask,buyVolume,sellVolume,buyMovingWeek,sellMovingWeek,buyOrdersCount,sellOrdersCount,minAsk,maxAsk,minBid,maxBid,bids,asks]]}`,
  levels are `[price, amount, orders]`, `bids` descending, `asks` ascending, rows ascending by time).
  Window at most 31 days, `levels` 1..30. At most `DEPTH_EXPORT:MAX_CONCURRENT` (default 4) run at once, otherwise
  HTTP 429 with `Retry-After`; `DEPTH_EXPORT:TIMEOUT_SECONDS` (default 120) bounds one request. Send `Accept-Encoding: gzip`.
  It is fast because only the top N levels are decoded straight from the stored MessagePack bytes (the data endpoint
  materialises both complete books per row and serialises them), cold S3 blocks are projected from their columns
  instead of being turned into row objects, and everything (legacy, S3 blocks, minute buckets, seconds table) is read
  lazily in pages/blocks in time order and written as it arrives, so nothing is buffered as one response. Errors before
  the first row return a 5xx; a failure mid-stream aborts the connection.
- `GET /OrderBook/{itemTag}/history?since&pageSize=1000&pagingState` lists every `order_book` row of the item placed
  since `since` (default 7 days ago, at most 8 days), including closed/expired/claimed ones and `filledAt`
  (first time persisted as fully filled, null if unknown), without player names. Cluster-internal: no ingress or
  SkyApi route forwards `/OrderBook`.

## Dropping the legacy 5-minute table (`QuickStatusMin`)

Nothing writes to `QuickStatusMin` any more; it only serves reads the R2 archive should answer as well. The archive sweep
alone does not prove that: it covers products of the current live state and stops after a run of empty buckets. The
audit reads the table itself and is the proof the drop requires.

**1. Switch the audit on** (needs `HISTORY_ARCHIVE__ENABLED=true` and a working R2 configuration)

| Setting | Default | Meaning |
|---|---|---|
| `HISTORY_ARCHIVE__LEGACY_AUDIT_ENABLED` | `false` | Runs the audit in the idle time between two archive sweeps |
| `HISTORY_ARCHIVE__LEGACY_AUDIT_CONSISTENCY` | `ALL` | Read consistency. Only `ALL` counts as proof: it needs every replica and sees rows that only one of them has |
| `HISTORY_ARCHIVE__LEGACY_AUDIT_PARTITION_PAUSE_MS` | `500` | Throttle: pause after each (product, quarter) partition |

It walks the token ring in 1024 ranges, lists the partitions that exist and compares each row (timestamp and all values,
order books byte by byte) with the blob of its 30-day bucket. Missing or less complete rows are merged into the blob,
written, read back and compared again. The archive keeps one row per 5-minute window, so a row that lost against an at
least equally good row of its window is counted as `superseded`, not as a difference. The audit sends no writes to
Scylla; reads at `ALL` can trigger read repair there. Progress is stored after every range in Redis
(`bazaar_archive:legacy_audit:v1:state`), a restart repeats at most one range.

**2. Check the result**

- Progress: `sky_bazaar_legacy_audit_ranges_open`, `sky_bazaar_legacy_audit_rows{result="ok|superseded|missing|mismatched|unresolved"}`,
  `sky_bazaar_legacy_audit_repaired_buckets`, `sky_bazaar_legacy_audit_errors` and the log lines starting with `Legacy audit`.
- Done: `sky_bazaar_legacy_audit_complete_timestamp` > 0, log `Legacy audit complete`, and Redis `bazaar_archive:legacy_audit:v1:complete`
  holds the time and counts. Check that partitions and rows are plausible and look at `superseded`: those rows are gone after the drop.
- Ranges with errors (a node down, R2 timeouts) are scanned again after the next sweep. After three such ranges in a row
  the audit pauses until then.
- `unresolved` rows withhold the marker. The log names product and bucket: the archived and the legacy row differ and
  neither is better (same time and sample count, or one has more samples and the other the order books), so nothing was overwritten.
  Decide by hand which one is right.
- To audit again, delete both Redis keys.

**3. Drop**

Set `HISTORY_ARCHIVE__DROP_LEGACY_TABLE=true`. After the start delay of the next process the table is dropped if a complete sweep and
a clean `ALL` audit are recorded. Otherwise the log says `not dropping the legacy table` with the missing Redis key, and
reads keep using it. Whether a reader uses the table depends on whether it exists, not on this setting, so the setting can be
removed afterwards. If the table is dropped by hand, restart the service.

After the drop R2 is the only copy: while it is unreachable, history older than the hot window is missing from the answers. Scylla
keeps an automatic `pre-drop` snapshot on every node, and the disk space with it, until `nodetool clearsnapshot`
removes it. That snapshot is also the way back.

## External CQL TLS preparation

Core 0.7.5 handles the existing `CASSANDRA` registration. To opt in, set
`CASSANDRA:TLS:CA_CERT_PATH`, `CERT_PATH` and `KEY_PATH`; use roots in the CA
bundle and a client leaf plus issuing intermediates in the certificate PEM.
Keep the existing CQL account/password, hosts and keyspace. Default name
verification uses each contacted IP. `CASSANDRA:TLS:SERVER_NAME` is an explicit
verified identity override, including normal CN fallback for a legacy no-SAN
server; it never disables chain or hostname validation. For the current Scylla
listener the reviewed overlap bundle includes its actual legacy CQL CA and the
shared root, with the verified legacy name `sky-client`.

Cassandra driver 3.23.0 reloads PEM material for new physical connections through
Core's per-connection hostname resolver; existing connections stay active. This
relies on the driver's callback ordering and must be reverified on a driver
upgrade. Use a writable ephemeral `HOME` for the current user's public client
intermediate store; no root or machine trust is installed. Mount projected PEM
files without `subPath`. When the existing `OLD_CASSANDRA:HOSTS` migration branch
is enabled, its distinct `OLD_CASSANDRA:TLS` section must be reviewed separately.

`/health/ready` reads only `SELECT key FROM system.local` with a five-second query
budget. It is a connection diagnostic; `/ready` still requires recent successful
CQL activity (reads can also refresh it). Promotion must prove both, plus fresh
known-product prices/history, independent Kafka consumer progress, Redis queue
behavior and unchanged archive safety flags.
Current Scylla does not request client certificates: healthy TLS with password
authentication does not prove CQL mTLS or presentation of a renewed client leaf.
Kafka batch consumption, internal HTTP/Redis and archive credentials/flags retain
their existing paths; no Core 0.7.6 single-topic rotation is enabled here.

Server-leaf replacement is blocked separately: these clients currently verify the
fixed name `sky-client`, while the six current server PKI roles allow per-node
DNS/IP identities. Do not issue and deploy per-node-only leaves under this client
configuration. Review a compatible common SAN or per-contact name migration first.
