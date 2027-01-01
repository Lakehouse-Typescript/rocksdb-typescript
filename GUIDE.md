# Storage guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Opening a database](#opening-a-database) · [Keys and writes](#keys-and-writes) · [Iteration and snapshots](#iteration-and-snapshots) · [Transactions](#transactions) · [Durability and recovery](#durability-and-recovery) · [Moving data](#moving-data) · [Verification](#verification)

The synchronous API works well for embedded tools and workers. Disk reads, writes, flushes and compaction run on the calling thread. Use a worker thread to keep a busy server's event loop responsive. The [orders example](examples/orders.mjs) covers a complete database lifecycle.

## Opening a database

`RocksDB.open()` creates an independent in-memory store. `RocksDB.open("./shop", options)` opens a persistent directory. Choose a new or empty directory for the first open. Use a local Linux filesystem with advisory locking, atomic renames and directory sync. The engine runs the util-linux `flock` command once per open. The kernel holds the lock until the directory descriptor closes, including after process exit.

| Option | Default | Effect |
| --- | --- | --- |
| `createIfMissing` | `true` | Initialize a new writable store on first open |
| `errorIfExists` | `false` | Set to `true` to require a fresh store |
| `readOnly` | `false` | Open an existing store with a shared reader lock |
| `sync` | `false` | Set to `true` to sync the write-ahead log before each write returns |
| `writeBufferSize` | 4 MiB | Approximate total memory target for pending records across families |
| `blockSize` | 16 KiB | Target size for a group of rows in an immutable table |
| `blockCacheSize` | 8 MiB | LRU budget in encoded bytes for table blocks. Zero turns caching off |
| `compactionTrigger` | 4 | Number of runs that trigger a merge into the next tier, minimum 2 |
| `mergeOperator` | optional | Synchronous function of the existing value, operand and key, returning the new value |

One writer has exclusive use of a directory. Multiple read-only handles can share it. A conflicting open raises `RocksDBError` with code `Busy`. For a separate reader alongside a writer, open a checkpoint. Close databases, snapshots, transactions and manual cursors in a `finally` block or with TypeScript's `using` syntax.

## Keys and writes

Strings encode as UTF-8. Buffers and other `Uint8Array` inputs preserve their bytes, including zero bytes. The engine copies input and output data. Keys compare in unsigned byte order. Encode positive integer keys as fixed-width big-endian bytes for numeric ordering.

`get` returns a `Buffer` or `undefined` for a missing key. `getText` decodes UTF-8. `multiGet` returns results in input order, including repeated keys and misses. `has` distinguishes an empty value from a missing entry.

For disk reads, `multiGet` groups requests by table block and reads each candidate block once per call. Repeated keys receive independent buffers. The temporary groups scale with the number of requested keys, so use batches to bound memory during large lookups.

```js
import { RocksDB, WriteBatch } from "rocksdb-typescript";

const db = RocksDB.open("./shop");
try {
  const audit = db.listColumnFamilies().includes("audit")
    ? db.columnFamily("audit")
    : db.createColumnFamily("audit");
  const batch = new WriteBatch()
    .put("order:1", "Oslo")
    .put("order:2", "Paris")
    .put("event:1", "Created two orders", audit);
  db.write(batch, { sync: true });
  console.log(audit.getText("event:1"));
} finally {
  db.close();
}
```

A batch applies in order and becomes visible as a unit across families. Use a family name or handle as the final argument of each batch operation. Handles track identity through a drop and recreation. `setSavePoint()`, `rollbackToSavePoint()` and `popSavePoint()` manage nested edits to the pending batch. `clear()` makes the batch reusable.

`deleteRange(start, end)` includes the start and excludes the end. It expands to individual deletions of visible keys, including earlier writes in the batch. `merge` resolves the configured operator before recording the result. For example, `mergeOperator: (value, part) => Buffer.concat([value ?? Buffer.alloc(0), part])` appends bytes. The log stores the resolved values, so recovery can replay them directly.

## Iteration and snapshots

```js
for (const [key, value] of db.iterator({
  prefix: "order:",
  gte: "order:1",
  lt: "order:9",
  reverse: true,
  limit: 5,
})) {
  console.log(key.toString(), value.toString());
}
```

Combine a prefix with one lower bound (`gt` or `gte`) and one upper bound (`lt` or `lte`). The iterator captures its view at creation. A `for...of` loop closes it on completion or early exit. For manual use, position the cursor with `seekToFirst()`, `seekToLast()`, `seek(key)` for the first key at or above the target, or `seekForPrev(key)` for the last key at or below it. Each seek resets the limit. While `valid()` is true, read `key()` and `value()` and move with `next()` or `prev()` in byte order. A read error clears the current row. Use a fresh seek to position the manual cursor on another readable block.

`db.snapshot()` captures all families. Read with `snapshot.get(key, family)`, `snapshot.iterator(options)` or a `{ snapshot }` read option. A snapshot holds immutable tables and a sorted view of pending records. Closing it releases those references. Iterators created from that snapshot hold their own references.

The first ordered read builds an index of pending records. After small writes, snapshots, transactions and iterators share unchanged pages with earlier views. Repeated writes to the same key contribute one edit to the next view. A bulk load can build a fresh index on its next ordered read.

## Transactions

`beginTransaction()` starts an optimistic transaction with a fixed snapshot and read-your-writes behavior. The commit checks every written key and every key read through `getForUpdate()`, including missing keys. Ordinary reads and scans use the snapshot. Use an explicit guard key with `getForUpdate()` and update it in each transaction that changes a protected range.

```js
const tx = db.beginTransaction();
try {
  const old = tx.getForUpdate("visits");
  tx.put("visits", String(BigInt(old?.toString() ?? "0") + 1n));
  tx.commit({ sync: true });
} finally {
  tx.close();
}
```

A conflicting commit raises `RocksDBError` with code `Conflict`. Retry the complete operation with a fresh transaction. `rollback()` and `close()` discard pending edits. Keep transactions short to bound the history needed for conflict checks.

## Durability and recovery

The TypeScript storage format uses a checksummed `MANIFEST.rts`, immutable sorted `.rts` tables and an active `.wal` file. Each batch is a RocksDB-style write batch framed with CRC32C checksums in 32 KiB log blocks. The default write returns after the operating system accepts the record. For durable acknowledgement, use `{ sync: true }`, call `db.syncWAL()` at a group boundary, or close the database normally. After a write reports an I/O error, reopen the database and verify the outcome before retrying.

- Recovery replays complete records and trims a partial final append on writable open. Checksum mismatches raise `Corruption`. Preserve the directory for inspection and restore from a verified checkpoint.
- `flush()` writes pending data to sorted files, syncs them and atomically publishes the new manifest. Automatic flushing runs before the next write once the memory target or twice that amount of log data has accumulated. A single batch can exceed the buffer target. The batch size estimate has a 1 GiB ceiling.
- Point reads use per-block Bloom filters and a sparse index. Scans merge ordered sources, preferring the newest copy of each key. `compactRange()` performs a full compaction across all families.
- `stats()` reports sequence, file sizes, memory estimates, flushes, compactions and cache activity. `latestSequenceNumber` is a `bigint` counting resolved mutations. `verifyChecksum()` checks the manifest, the WAL and all current table blocks, bypassing the block cache. It also checks that open files still match their directory entries. If verification reports `Corruption`, the handle stops accepting writes. Close it and reopen a verified store to resume writing.

## Moving data

Use a fresh destination for each checkpoint or export.

| Goal | Library | CLI command after `--db=shop` |
| --- | --- | --- |
| Independent TypeScript database, including pending writes | `db.checkpoint("./copy")` | `checkpoint ./copy` |
| Directory for native RocksDB | `db.exportNative("./native")` | `export_native ./native` |
| External SST for one family | `db.exportSst("./orders.sst")` | `export_sst ./orders.sst` |
| Apply a supported external SST atomically | `db.ingestExternalFile("./orders.sst")` | `ingest ./orders.sst` |

The native export writes a RocksDB manifest, identity and WAL with current values, family IDs and fresh sequence numbers. Open the exported directory with native RocksDB using its bytewise comparator and all listed column families. The original directory stays in TypeScript format.

For the reverse direction, use RocksDB's [SstFileWriter](https://github.com/meta/rocksdb/wiki/Creating-and-Ingesting-SST-files) to produce external bytewise puts. Import the file before native ingestion assigns a global sequence number. On disk, ingestion streams records into a new sorted run and publishes it after validation. Incoming keys replace older values. The in-memory store stages the import as a batch.

`writeSstFile(path, entries)` takes a nonempty iterable of strictly increasing key/value pairs and writes format 2 with CRC32C. `readSstFile(path)` yields ordered buffer pairs. Consume the full iterable to verify all data blocks. The reader supports external file version 2 with sequence zero, binary indexes, block formats 0 through 6, and blocks up to 256 MiB. Supported checksums include CRC32C, xxHash32, xxHash64 and XXH3. Supported encodings include uncompressed blocks, Snappy, Zstandard, and format 2+ zlib, LZ4 and LZ4HC. A file using a different comparator, record type, dictionary or index layout raises `NotSupported`.

Use `node dist/cli.js --help` for all commands. `--hex` accepts keys and values such as `0x00FF`. Use `--key_hex` or `--value_hex` for just one side. `--column_family=NAME` selects a family.

## Verification

From a source checkout, run `npm ci` and `npm test`. The additional checks run locally on demand.

| Command | Coverage |
| --- | --- |
| `npm run typecheck` and `npm run lint` | TypeScript checks and formatting |
| `npm run test:package` | Clean npm install, strict TypeScript consumer and both command names |
| `npm run test:crash` | Linux process termination during writes, flushes, compaction, SST ingestion and manifest publication |
| `npm run test:large` | Stream 100,000 rows from an external SST with a 64 MiB V8 heap limit, then reopen and verify every value |
| `ROCKSDB_JAR=/path/to/rocksdbjni.jar npm run test:reference` | Native operation comparisons, checkpoint replay, WAL bytes and SST exchange with a local JDK and RocksDB JNI |
| `npm run benchmark -- 50000` | Batched writes with a final sync, compaction, point reads and an ordered scan |

The reference suite uses temporary directories. RocksDB JNI 9.8.4 is the baseline for the complete suite.
