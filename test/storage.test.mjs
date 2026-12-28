import assert from "node:assert/strict";
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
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
