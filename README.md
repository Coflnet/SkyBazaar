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

**1. Roll out in two steps** (needs `HISTORY_ARCHIVE__ENABLED=true` and a working R2 configuration)

Images from before the audit write blobs without looking at what another instance wrote, and can take audited rows out again.

Before rolling out or rolling back the image, apply `HISTORY_ARCHIVE__DELETE_ARCHIVED=false` separately.
Wait for archive writers using the previous setting to drain before changing the image.

1. Deploy this version with the audit off and wait until no pod with an older image is left.
2. Only then switch the audit on, as a separate configuration rollout. It has to start without progress: the Redis keys
   `bazaar_archive:legacy_audit:state` and `bazaar_archive:legacy_audit:complete` must not exist.

After any rollback to an older image: go back to step 1, delete both keys and let the audit run again. Do not roll back to
an older image after the drop: its archive sweep can thin out blobs again, and the table is no longer there to repair them.

| Setting | Default | Meaning |
|---|---|---|
| `HISTORY_ARCHIVE__LEGACY_AUDIT_ENABLED` | `false` | Runs the audit in the idle time between two archive sweeps |
| `HISTORY_ARCHIVE__LEGACY_AUDIT_PARTITION_PAUSE_MS` | `500` | Throttle: pause after each (product, quarter) partition |

It walks the token ring in 1024 ranges, lists the partitions that exist and compares each row (exact time and all
values, order books byte by byte) with the blob of its 30-day bucket. Every row whose time is not in the blob is added,
also when the blob already has another row of the same 5-minute window; archived rows are never changed or removed. The
blob is read back and has to hold the earlier archived rows and the table's rows. Sweep and audit write a blob only if
it still has the version they read (`If-Match`/`If-None-Match`), otherwise they merge again. The audit sends no writes
to Scylla; reads at `ALL` can trigger read repair there. Progress is stored after every range in Redis
(`bazaar_archive:legacy_audit:state`), a restart repeats at most one range. The verified version (ETag) of every blob is
kept in the hash `bazaar_archive:legacy_audit:blobs`. The completion marker binds that exact list of versions,
and restarting an audit invalidates the marker and clears the previous manifest. Rows inside the configured hot retention
window leave the audit incomplete until the readers can retrieve them from the archive.

**2. Check the result**

- Progress: `sky_bazaar_legacy_audit_ranges_open`, `sky_bazaar_legacy_audit_rows{result="ok|added|unresolved"}`,
  `sky_bazaar_legacy_audit_repaired_buckets`, `sky_bazaar_legacy_audit_errors` and the log lines starting with `Legacy audit`.
- Done: `sky_bazaar_legacy_audit_complete_timestamp` > 0, log `Legacy audit complete`, and Redis `bazaar_archive:legacy_audit:complete`
  holds the time and counts. Check that partitions and rows are plausible.
- Ranges with errors (a node down, R2 timeouts) are scanned again after the next sweep. After three such ranges in a row
  the audit pauses until then.
- `unresolved` rows withhold the marker: the archive has other values for exactly the same time. The log names product and
  bucket. Nothing was overwritten; decide by hand which row is right. Blobs of format v1 (no order books) would show up here
  with their first row; none should exist, R2 was only switched on after format v2.
- The archive sweep has the same rule for hot rows: `sky_bazaar_archive_hot_conflicts` counts buckets whose hot partitions it
  keeps because the blob has other values for the same time.
- `sky_bazaar_archive_write_conflicts` counts merges repeated because another writer changed the blob.
- To audit again, delete the keys `bazaar_archive:legacy_audit:state` and `bazaar_archive:legacy_audit:complete`.

**3. Drop**

Run the audit from one owner against the same table and archive throughout. During the final gate, keep
legacy-table DDL and writes and other archive writers paused.

Set `HISTORY_ARCHIVE__DROP_LEGACY_TABLE=true`. After the start delay of the next process the table is dropped if a
complete sweep and a clean audit are recorded. The audit counts only for the table with the same id, the same R2
endpoint, bucket, prefix and hot retention window, at `ALL`, with all 1024 ranges listed, and once it is two hours old: until then another pod
can answer from a blob it cached earlier. Right before the drop the version of every audited blob is compared with the
recorded one; if one was changed, by whatever writer, the drop is refused and the audit has to run again. Otherwise the
log says `not dropping the legacy table` with the reason, and reads keep using it; restart the service to try again.
Whether a reader uses the table depends on whether it exists, not on this setting, so the setting can be removed
afterwards. Running pods notice a drop, also a manual one, at their next read of the table.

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
