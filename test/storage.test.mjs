import assert from "node:assert/strict";
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  statSync,
  truncateSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import test from "node:test";
import { RocksDB, WriteBatch } from "rocksdb-typescript";
import { fixture, pairs } from "./fixture.mjs";

const corruption = { code: "Corruption" };
const catalog = (path) => join(path, "MANIFEST.rts");
const file = (path, ext) =>
  join(
    path,
    readdirSync(path).find(
      (name) => name.endsWith(ext) && !name.startsWith("MANIFEST"),
    ),
  );
const flip = (path, index) => {
  const data = readFileSync(path);
  data[index < 0 ? data.length + index : index] ^= 0x80;
  writeFileSync(path, data);
};

test("writer exclusion, shared readers, read-only guards and open policies", (t) => {
  const { db, root, path, open } = fixture(t);
  const missing = join(root, "missing");
  assert.throws(() => open({ createIfMissing: false }, missing), {
    code: "NotFound",
  });
  assert.throws(() => open({ readOnly: true }, missing), { code: "NotFound" });
  assert.equal(existsSync(missing), false);
  assert.throws(() => open(), { code: "Busy" });
  db.put("a", "A");
  db.close();
  assert.throws(() => open({ errorIfExists: true }), { code: "AlreadyExists" });
  const one = open({ readOnly: true }),
    two = open({ readOnly: true });
  assert.equal(two.getText("a"), "A");
  assert.throws(() => open(), { code: "Busy" });
  for (const mutate of [
    () => one.put("x", "x"),
    () => one.write(new WriteBatch()),
    () => one.delete("a"),
    () => one.flush(),
    () => one.compactRange(),
    () => one.createColumnFamily("cf"),
    () => one.beginTransaction(),
    () => one.ingestExternalFile("x"),
    () => one.syncWAL(),
  ])
    assert.throws(mutate, { code: "ReadOnly" });
  one.checkpoint(join(root, "snapshot"));
  one.close();
  two.close();
  const writer = open({ createIfMissing: false });
  assert.equal(writer.getText("a"), "A");
  writer.close();
  assert.ok(existsSync(catalog(path)));
});

test("creation protects foreign directories and incomplete databases", (t) => {
  const { db, path, root, open } = fixture(t);
  const foreign = join(root, "native");
  mkdirSync(foreign);
  writeFileSync(join(foreign, "CURRENT"), "MANIFEST-000001\n");
  assert.throws(() => open({}, foreign), { code: "InvalidArgument" });
  assert.deepEqual(readdirSync(foreign), ["CURRENT"]);
  db.put("table", "still there");
  db.flush();
  db.put("wal", "still there");
  db.close();
  const manifest = readFileSync(catalog(path));
  rmSync(catalog(path));
  const names = readdirSync(path);
  assert.throws(() => open(), corruption);
  assert.deepEqual(readdirSync(path), names);
  writeFileSync(catalog(path), manifest);
  const recovered = open();
  assert.deepEqual(pairs(recovered.iterator()), [
    ["table", "still there"],
    ["wal", "still there"],
  ]);
});

test("recovery discards only a torn final batch and appends after the last complete record", (t) => {
  const { db, open, path } = fixture(t);
  const cf = db.createColumnFamily("meta");
  db.put("keep", Buffer.alloc(80000, 65));
  db.syncWAL();
  const safe = db.stats().walBytes;
  db.write(
    new WriteBatch()
      .delete("keep")
      .put("k", Buffer.alloc(98000, 42), cf)
      .put("done", "yes"),
  );
  db.close();
  const wal = file(path, ".wal");
  const torn = statSync(wal).size - 3;
  truncateSync(wal, torn);
  const reader = open({ readOnly: true });
  assert.deepEqual(reader.get("keep"), Buffer.alloc(80000, 65));
  assert.equal(reader.columnFamily("meta").get("k"), undefined);
  reader.close();
  assert.equal(statSync(wal).size, torn);
  const writer = open();
  assert.equal(statSync(wal).size, safe);
  assert.equal(writer.latestSequenceNumber, 1n);
  writer.put("new", "record");
  writer.close();
  appendFileSync(wal, Buffer.of(1, 2, 3));
  const again = open();
  assert.equal(again.latestSequenceNumber, 2n);
  assert.equal(again.getText("new"), "record");
  assert.equal(again.has("done"), false);
  again.verifyChecksum();
});

for (const scenario of ["last batch", "earlier batch", "last fragment"]) {
  test(`a damaged length in a complete ${scenario} preserves the WAL`, (t) => {
    const { db, open, path } = fixture(t, { sync: true });
    db.put("keep", "0");
    const fragmented = scenario === "last fragment";
    const offset = fragmented ? 32768 : db.stats().walBytes;
    const value = Buffer.alloc(fragmented ? 40000 : 2, 65);
    db.write(new WriteBatch().put("id", "1").put("total", value));
    if (scenario === "earlier batch") db.put("later", "2");
    const sequence = db.latestSequenceNumber;
    db.close();

    const wal = file(path, ".wal");
    const original = readFileSync(wal);
    const damaged = Buffer.from(original);
    // Enlarge the declared length past EOF while staying inside the block.
    damaged[offset + 5] ^= 0x20;
    writeFileSync(wal, damaged);
    for (const readOnly of [true, false]) {
      assert.throws(() => open({ readOnly }), corruption);
      assert.deepEqual(readFileSync(wal), damaged);
    }
    writeFileSync(wal, original);
    const restored = open();
    restored.verifyChecksum();
    assert.equal(restored.latestSequenceNumber, sequence);
    assert.deepEqual(restored.get("total"), value);
    if (scenario === "earlier batch")
      assert.equal(restored.getText("later"), "2");
  });
}

for (const target of [
  "manifest",
  "wal",
  "table index",
  "table data",
  "missing table",
  "missing wal",
]) {
  test(
    "integrity failure preserves files and releases the lock for " + target,
    (t) => {
      const { db, open, path } = fixture(t);
      db.put("table", "stored");
      db.flush();
      db.put("wal", "stored");
      assert.equal(db.getText("table"), "stored");
      const where =
        target === "manifest"
          ? catalog(path)
          : file(path, target.includes("wal") ? ".wal" : ".rts");
      const original = readFileSync(where);
      if (target.startsWith("missing")) rmSync(where);
      else flip(where, target === "table data" ? 0 : -1);
      assert.throws(() => db.verifyChecksum(), corruption);
      db.close();
      if (target === "table data") {
        const damaged = open();
        assert.throws(() => damaged.get("table"), corruption);
        assert.throws(() => damaged.compactRange(), corruption);
        damaged.close();
      } else assert.throws(() => open(), corruption);
      writeFileSync(where, original);
      const fixed = open();
      fixed.verifyChecksum();
      assert.deepEqual(pairs(fixed.iterator()), [
        ["table", "stored"],
        ["wal", "stored"],
      ]);
    },
  );
}

test("verification distinguishes growth of the active log from a torn append at open", (t) => {
  const { db, path, open } = fixture(t, { sync: true });
  db.put("a", "first");
  const wal = file(path, ".wal");
  const complete = db.stats().walBytes;
  appendFileSync(wal, Buffer.of(5, 6, 7, 8, 9, 10));
  assert.throws(() => db.verifyChecksum(), corruption);
  assert.throws(() => db.put("b", "second"), { code: "IOError" });
  db.close();

  const reader = open({ readOnly: true });
  reader.verifyChecksum();
  assert.equal(reader.getText("a"), "first");
  reader.close();
  assert.equal(statSync(wal).size, complete + 6);
  const writer = open();
  assert.equal(statSync(wal).size, complete);
  writer.put("b", "second");
  writer.close();
  assert.equal(open().getText("b"), "second");
});

test("verification catches a replaced log before a write can use its old descriptor", (t) => {
  const { db, path, open } = fixture(t, { sync: true });
  db.put("a", "first");
  const wal = file(path, ".wal");
  const data = readFileSync(wal);
  writeFileSync(wal + ".copy", data);
  renameSync(wal + ".copy", wal);
  assert.throws(() => db.verifyChecksum(), corruption);
  assert.throws(() => db.put("b", "second"), { code: "IOError" });
  db.close();
  assert.deepEqual(readFileSync(wal), data);
  const writer = open();
  writer.put("b", "second");
  writer.close();
  assert.deepEqual(pairs(open().iterator()), [
    ["a", "first"],
    ["b", "second"],
  ]);
});

test("verification checks the current table path while snapshots keep their own files", (t) => {
  const { db, path, open } = fixture(t, { blockCacheSize: 0 });
  db.put("key", "original");
  db.flush();
  const snapshot = db.snapshot();
  db.put("key", "current");
  db.compactRange();
  db.verifyChecksum();

  const table = file(path, ".rts");
  const data = readFileSync(table);
  const replacement = table + ".copy";
  writeFileSync(replacement, data);
  flip(replacement, 0);
  renameSync(replacement, table);
  assert.throws(() => db.verifyChecksum(), corruption);
  assert.throws(() => db.compactRange(), { code: "IOError" });
  assert.equal(snapshot.get("key").toString(), "original");
  assert.deepEqual(pairs(snapshot.iterator()), [["key", "original"]]);
  db.close();
  const reopened = open({ readOnly: true });
  assert.throws(() => reopened.verifyChecksum(), corruption);
});

test("failed cursor reads clear the previous row and allow a fresh seek", (t) => {
  const { db, path } = fixture(t, { blockSize: 1, blockCacheSize: 0 });
  for (const key of ["a", "b", "c"]) db.put(key, key);
  db.flush();
  // One 8-byte header, two bytes of data and a 4-byte checksum per block.
  flip(file(path, ".rts"), 14);
  const cursor = db.iterator({ limit: 2 });
  for (const read of [
    () => cursor.seekToFirst().next(),
    () => cursor.seekToLast().prev(),
    () => cursor.seek("a").seek("b"),
    () => cursor.seekForPrev("c").seekForPrev("b"),
  ]) {
    assert.throws(read, corruption);
    assert.equal(cursor.valid(), false);
    assert.throws(() => cursor.key(), { code: "InvalidArgument" });
    assert.throws(() => cursor.value(), { code: "InvalidArgument" });
    assert.equal(cursor.seek("c").key().toString(), "c");
    assert.equal(cursor.seekForPrev("a").value().toString(), "a");
  }
});

test("bloom-filtered point reads share a bounded cache and tombstones hide older levels", (t) => {
  const { db, open } = fixture(t, {
    blockSize: 16,
    blockCacheSize: 100,
    compactionTrigger: 2,
  });
  for (const k of ["a", "b", "c", "d"]) {
    db.put(k, k.repeat(6));
    db.flush();
  }
  db.delete("b");
  db.flush();
  assert.equal(db.has("b"), false);
  db.get("d");
  db.get("d");
  assert.ok(db.stats().blockCacheHits > 0);
  assert.ok(db.stats().blockCacheBytes <= 100);
  db.put("z", "z");
  db.flush();
  assert.equal(db.has("b"), false);
  db.compactRange();
  assert.equal(db.stats().tableFiles, 1);
  assert.equal(db.stats().memTableBytes, 0);
  db.close();
  const other = open({ blockCacheSize: 0 });
  assert.deepEqual(pairs(other.iterator()), [
    ["a", "aaaaaa"],
    ["c", "cccccc"],
    ["d", "dddddd"],
    ["z", "z"],
  ]);
  assert.equal(other.stats().blockCacheBytes, 0);
  other.deleteRange("", "zz");
  other.compactRange();
  assert.equal(other.stats().tableFiles, 0);
});

test("multiGet reads each candidate block once and respects newer values and tombstones", (t) => {
  const { db } = fixture(t, { blockSize: 64, blockCacheSize: 0 });
  const audit = db.createColumnFamily("audit");
  const keys = Array.from({ length: 96 }, (_, i) => Buffer.of(0, i, 255));
  const write = new WriteBatch();
  for (const key of keys) write.put(key, key, audit);
  db.write(write);
  db.flush();
  const pinned = db.snapshot();
  try {
    const probes = keys.map((_, i) => keys[(i * 59) % keys.length]);
    probes.push(probes[0], Buffer.of(255), probes[0]);
    const start = db.stats().blockCacheMisses;
    const values = audit.multiGet(probes);
    const reads = db.stats().blockCacheMisses - start;
    assert.deepEqual(values, [...probes.slice(0, -2), undefined, probes[0]]);
    assert.ok(reads > 1);
    const beforeScan = db.stats().blockCacheMisses;
    assert.equal([...audit.iterator()].length, keys.length);
    assert.equal(reads, db.stats().blockCacheMisses - beforeScan);
    values[0].fill(42);
    assert.deepEqual(values.at(-1), probes[0]);
    const joined = Buffer.concat([keys[0], keys[1], keys[2]]);
    const views = [joined.subarray(3, 6), joined.subarray(0, 3)];
    const hits = audit.multiGet(views);
    joined.fill(9);
    assert.deepEqual(hits, [keys[1], keys[0]]);
    hits[0].fill(10);
    assert.deepEqual(audit.get(keys[1]), keys[1]);

    audit.delete(keys[0]);
    audit.put(keys[1], "newer");
    db.flush();
    audit.put(keys[2], "newest");
    audit.delete(keys[3]);
    const mixed = [keys[0], keys[1], keys[2], keys[3], keys[4], keys[0]];
    const expected = [
      undefined,
      Buffer.from("newer"),
      Buffer.from("newest"),
      undefined,
      keys[4],
      undefined,
    ];
    assert.deepEqual(audit.multiGet(mixed), expected);
    db.compactRange();
    assert.deepEqual(audit.multiGet(mixed), expected);
    assert.deepEqual(pinned.multiGet(mixed, audit), mixed);
    assert.equal(db.stats().blockCacheBytes, 0);
  } finally {
    pinned.close();
  }
});

test("a smaller compaction trigger consumes all files in an overfull tier", (t) => {
  const { db, open } = fixture(t, { compactionTrigger: 8 });
  for (let i = 0; i < 7; i++) {
    db.put("k" + i, "" + i);
    db.flush();
  }
  db.close();
  const smaller = open({ compactionTrigger: 2 });
  smaller.put("k7", "7");
  smaller.flush();
  smaller.close();
  const again = open();
  assert.deepEqual(
    pairs(again.iterator()),
    Array.from({ length: 8 }, (_, i) => ["k" + i, "" + i]),
  );
});

test("storage options reject invalid limits before creating files", () => {
  for (const opts of [
    { writeBufferSize: 0 },
    { blockSize: -1 },
    { compactionTrigger: 1 },
    { blockCacheSize: NaN },
  ])
    assert.throws(() => RocksDB.open(undefined, opts), {
      code: "InvalidArgument",
    });
});
