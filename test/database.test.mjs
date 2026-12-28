import test from "node:test";
import assert from "node:assert/strict";
import { join } from "node:path";
import { readFileSync, writeFileSync } from "node:fs";
import {
  RocksDB,
  RocksDBError,
  WriteBatch,
  readSstFile,
} from "rocksdb-typescript";
import { fixture, pairs } from "./fixture.mjs";

test("byte ownership and UTF-8 reads preserve empty data, duplicates and missing keys", () => {
  const db = RocksDB.open();
  const key = new Uint8Array([0, 255]);
  const data = Buffer.from([0, 128, 255]);
  const real = Buffer.from(key);
  const batch = new WriteBatch().put(key, data).put("", "").put("서울", "東京");
  key.fill(1);
  data.fill(2);
  db.write(batch);
  batch.clear();
  assert.equal(db.getText(""), "");
  assert.equal(db.has(""), true);
  assert.equal(db.has("missing"), false);
  assert.equal(db.getText("서울"), "東京");
  const values = db.multiGet([real, "missing", real, ""]);
  values[0].fill(7);
  assert.deepEqual(values, [
    Buffer.alloc(3, 7),
    undefined,
    Buffer.of(0, 128, 255),
    Buffer.alloc(0),
  ]);
  db.get(real).fill(8);
  const it = db.iterator().seek(real);
  it.key().fill(3);
  it.value().fill(4);
  assert.deepEqual(it.key(), real);
  assert.deepEqual(db.get(real), Buffer.of(0, 128, 255));
  assert.throws(() => db.put(12, "x"), RocksDBError);
  db.close();
  db.close();
  assert.equal(it.valid(), false);
  assert.throws(() => db.get(real), { code: "Closed" });
  assert.throws(() => it.seekToLast(), { code: "Closed" });
});

test("batch savepoints, ordered range deletion and merge are atomic across families", (t) => {
  const { db, open } = fixture(t, {
    mergeOperator: (old, operand) =>
      Buffer.concat([old ?? Buffer.alloc(0), operand]),
  });
  const cf = db.createColumnFamily("other");
  db.write(
    new WriteBatch().put("b", "old").put("c", "keep").put("b", "first", cf),
  );
  db.flush();
  const batch = new WriteBatch()
    .put("a", "new")
    .setSavePoint()
    .put("c", "skip")
    .setSavePoint()
    .delete("c")
    .popSavePoint()
    .rollbackToSavePoint()
    .deleteRange("a", "c")
    .merge("a", "fresh")
    .merge("a", "!")
    .put("b", "again")
    .merge("b", "2", cf)
    .deleteRange("b", "b", cf);
  assert.equal(batch.count, 7);
  assert.throws(() => batch.rollbackToSavePoint(), { code: "InvalidArgument" });
  assert.throws(() => batch.deleteRange("b", "a"), { code: "InvalidArgument" });
  const seq = db.latestSequenceNumber;
  assert.throws(() => db.write(batch.put("x", "bad", "unknown")), {
    code: "NotFound",
  });
  assert.equal(db.latestSequenceNumber, seq);
  assert.equal(cf.get("b").toString(), "first");
  assert.equal(db.has("a"), false);
  db.write(
    batch
      .clear()
      .put("a", "new")
      .deleteRange("a", "c")
      .merge("a", "fresh")
      .merge("a", "!")
      .put("b", "again")
      .merge("b", "2", cf)
      .deleteRange("b", "b", cf),
    { sync: true },
  );
  db.write(new WriteBatch());
  db.close();
  const copy = open();
  assert.deepEqual(pairs(copy.iterator()), [
    ["a", "fresh!"],
    ["b", "again"],
    ["c", "keep"],
  ]);
  assert.deepEqual(pairs(copy.columnFamily("other").iterator()), [
    ["b", "first2"],
  ]);
  assert.throws(() => copy.merge("a", "x"), { code: "InvalidArgument" });
});

test("failed and reentrant merge operators leave the entire batch untouched", (t) => {
  const { db, open } = fixture(t, {
    mergeOperator(old, operand, key) {
      old?.fill(0);
      key.fill(0);
      if (operand.toString() === "fail") throw new Error("merge failed");
      db.put("reentrant", "bad");
    },
  });
  db.put("k", "ok");
  for (const operand of ["fail", "write"]) {
    const batch = new WriteBatch().put("before", "bad").merge("k", operand);
    assert.throws(() => db.write(batch), /merge failed|already in progress/);
    assert.equal(db.latestSequenceNumber, 1n);
    assert.deepEqual(pairs(db.iterator()), [["k", "ok"]]);
  }
  db.close();
  assert.deepEqual(pairs(open().iterator()), [["k", "ok"]]);
});

test("seek and reverse seek remain inside prefix and explicit bounds", (t) => {
  const { db } = fixture(t, { blockSize: 1, blockCacheSize: 0 });
  const keys = ["", "00", "00ff", "ff", "ff00", "ffff", "ffff00", "ffffffff"];
  for (const key of keys) db.put(Buffer.from(key, "hex"), key);
  db.flush();
  db.delete(Buffer.of(255, 0));
  db.put(Buffer.of(255, 1), "ff01");
  const read = (opts) => [...db.iterator(opts)].map(([k]) => k.toString("hex"));
  const prefix = Buffer.of(255);
  assert.deepEqual(read({ prefix, reverse: true, limit: 3 }), [
    "ffffffff",
    "ffff00",
    "ffff",
  ]);
  assert.deepEqual(read({ prefix, gt: prefix, lte: Buffer.of(255, 255) }), [
    "ff01",
    "ffff",
  ]);
  assert.deepEqual(read({ prefix: Buffer.of(0) }), ["00", "00ff"]);
  assert.deepEqual(read({ prefix: "", limit: 0 }), []);
  assert.deepEqual(read({ gt: "z", lt: "a" }), []);
  assert.throws(() => read({ gte: "a", gt: "a" }), { code: "InvalidArgument" });
  assert.throws(() => read({ limit: -1 }), { code: "InvalidArgument" });
  const it = db.iterator({ prefix, lt: Buffer.of(255, 255, 0) });
  prefix.fill(0);
  assert.equal(it.valid(), false);
  assert.equal(it.seekToFirst().value().toString(), "ff");
  assert.equal(it.seek(Buffer.of(255, 0)).value().toString(), "ff01");
  assert.equal(it.prev().value().toString(), "ff");
  assert.equal(it.next().next().value().toString(), "ffff");
  assert.equal(it.next().valid(), false);
  assert.equal(it.seekForPrev(Buffer.of(255, 0)).value().toString(), "ff");
  assert.equal(it.seekForPrev(Buffer.of(0)).valid(), false);
  assert.equal(it.seekToLast().value().toString(), "ffff");
  assert.equal(it.seek(Buffer.of(255, 255, 255)).valid(), false);
  it.close();
});

test("iterators and snapshots pin the view at creation across compactions and drops", (t) => {
  const { db } = fixture(t, { writeBufferSize: 1, compactionTrigger: 2 });
  const family = db.createColumnFamily("😀");
  family.put("old", "1");
  db.flush();
  family.put("pending", "2");
  db.put("x", "0");
  const iterator = family.iterator();
  const view = db.snapshot();
  const fromSnapshot = view.iterator({ columnFamily: family });
  family.delete("old");
  family.put("new", "3");
  db.put("x", "1");
  db.compactRange();
  db.dropColumnFamily(family);
  const replacement = db.createColumnFamily("😀");
  assert.notEqual(family.id, replacement.id);
  assert.throws(() => family.put("bad", "4"), { code: "NotFound" });
  assert.throws(
    () => db.write(new WriteBatch().delete("x").put("bad", "4", family)),
    { code: "NotFound" },
  );
  assert.equal(replacement.get("old"), undefined);
  assert.equal(view.get("old", "😀").toString(), "1");
  assert.equal(family.get("pending", { snapshot: view }).toString(), "2");
  assert.equal(db.getText("x", { snapshot: view }), "0");
  assert.equal(db.getText("x"), "1");
  assert.throws(() => replacement.get("old", { snapshot: view }), {
    code: "NotFound",
  });
  view.close();
  assert.throws(() => view.get("old"), { code: "Closed" });
  for (const it of [iterator, fromSnapshot])
    assert.deepEqual(pairs(it), [
      ["old", "1"],
      ["pending", "2"],
    ]);
  assert.throws(() => db.dropColumnFamily("default"), {
    code: "InvalidArgument",
  });
  assert.throws(() => db.createColumnFamily("😀"), { code: "AlreadyExists" });
  assert.throws(() => db.createColumnFamily(""), { code: "InvalidArgument" });
});

test("cross-database handles and snapshots are rejected", () => {
  const a = RocksDB.open(),
    b = RocksDB.open();
  const s = a.snapshot();
  assert.throws(() => b.get("a", { snapshot: s }), { code: "InvalidArgument" });
  assert.throws(
    () => b.put("x", "y", { columnFamily: a.columnFamily("default") }),
    { code: "NotFound" },
  );
  a.close();
  b.close();
});

test("optimistic transactions support read-your-writes and detect changes even after compaction", (t) => {
  const { db, open } = fixture(t);
  const cf = db.createColumnFamily("f");
  db.put("balance", "100");
  const a = db.beginTransaction(),
    b = db.beginTransaction();
  a.put("balance", "70").put("id", "debit", cf);
  assert.equal(a.get("balance").toString(), "70");
  assert.equal(b.get("balance").toString(), "100");
  assert.equal(b.get("id", cf), undefined);
  const view = a.iterator();
  a.commit();
  assert.equal(b.get("balance").toString(), "100");
  db.compactRange();
  b.put("balance", "50").delete("id", cf);
  assert.throws(() => b.commit(), { code: "Conflict" });
  assert.deepEqual(pairs(view), [["balance", "70"]]);
  assert.throws(() => b.get("balance"), { code: "Closed" });
  const watch = db.beginTransaction();
  assert.equal(watch.getForUpdate("missing", cf), undefined);
  db.write(new WriteBatch().put("missing", "1", cf).delete("missing", cf));
  assert.throws(() => watch.put("bad", "yes").commit(), { code: "Conflict" });
  const tx = db.beginTransaction();
  tx.delete("balance");
  assert.deepEqual([...tx.iterator()], []);
  tx.rollback();
  const disjoint = db.beginTransaction();
  db.put("unrelated", "value");
  disjoint.put("ok", "yes").commit({ sync: true });
  const stale = db.beginTransaction();
  stale.put("pending", "x", cf);
  db.dropColumnFamily(cf);
  db.createColumnFamily(cf.name);
  assert.throws(() => stale.commit(), { code: "Conflict" });
  db.close();
  const reopened = open();
  assert.deepEqual(pairs(reopened.iterator()), [
    ["balance", "70"],
    ["ok", "yes"],
    ["unrelated", "value"],
  ]);
});

test("checkpoints include pending state, isolate subsequent writes and preserve family IDs", (t) => {
  const { db, root, open } = fixture(t);
  const dest = join(root, "deep", "checkpoint");
  db.put("k", "first");
  db.flush();
  const cf = db.createColumnFamily("index");
  cf.put("k", "entry");
  db.put("k", "second");
  db.checkpoint(dest);
  const seq = db.latestSequenceNumber;
  db.delete("k");
  db.dropColumnFamily(cf);
  db.compactRange();
  assert.throws(() => db.checkpoint(dest), { code: "AlreadyExists" });
  const other = open({}, dest);
  assert.equal(other.latestSequenceNumber, seq);
  assert.equal(other.columnFamily("index").id, cf.id);
  assert.equal(other.getText("k"), "second");
  assert.equal(other.columnFamily("index").get("k").toString(), "entry");
  other.put("copy", "yes");
  assert.equal(db.has("copy"), false);
  other.verifyChecksum();
});

test("SST ingestion verifies every block before atomically replacing existing keys", (t) => {
  const { db, root, open } = fixture(t);
  const file = join(root, "in.sst");
  const cf = db.createColumnFamily("bulk");
  const batch = new WriteBatch();
  for (let i = 0; i < 500; i++) batch.put("k" + i, Buffer.alloc(100, i), cf);
  db.write(batch);
  const view = db.snapshot();
  cf.delete("k10");
  cf.exportSst(file, { snapshot: view });
  view.close();
  db.put("k10", "existing");
  const broken = readFileSync(file);
  broken[35000] ^= 1;
  const bad = join(root, "bad.sst");
  writeFileSync(bad, broken);
  const seq = db.latestSequenceNumber;
  assert.throws(() => db.ingestExternalFile(bad), { code: "Corruption" });
  assert.equal(db.latestSequenceNumber, seq);
  assert.equal(db.getText("k10"), "existing");
  assert.equal(db.get("k1"), undefined);
  db.ingestExternalFile(file);
  db.close();
  assert.deepEqual([...open().iterator()], [...readSstFile(file)]);
});

test("memory-only deletes release overwritten rows and preserve snapshots", () => {
  const db = RocksDB.open();
  db.put("k", "v");
  const snapshot = db.snapshot();
  db.delete("k");
  for (let i = 0; i < 1000; i++) db.delete("absent" + i);
  assert.equal(db.stats().memTableBytes, 0);
  assert.equal(snapshot.get("k").toString(), "v");
  db.close();
});

test("overlapping transactions keep conflicts until the last affected reader finishes", (t) => {
  const { db, open } = fixture(t);
  const first = db.beginTransaction();
  db.put("a", "1");
  const middle = db.beginTransaction();
  db.put("b", "1");
  const last = db.beginTransaction();
  db.put("a", "2");
  first.rollback();
  assert.throws(() => middle.put("b", "2").commit(), { code: "Conflict" });
  assert.throws(() => last.put("a", "3").commit(), { code: "Conflict" });
  const other = db.createColumnFamily("other");
  const txn = db.beginTransaction().put("x", "bad", other);
  assert.throws(
    () =>
      txn.commit({
        get sync() {
          db.dropColumnFamily(other);
          return true;
        },
      }),
    { code: "Conflict" },
  );
  db.close();
  assert.deepEqual(pairs(open().iterator()), [
    ["a", "2"],
    ["b", "1"],
  ]);
});

test("streamed ingestion keeps an older view and conflicts only on imported keys", (t) => {
  const { db, root, open } = fixture(t, {
    compactionTrigger: 2,
    blockSize: 27,
  });
  const cf = db.createColumnFamily("source");
  const file = join(root, "bulk.sst");
  cf.put("a", "from-file");
  cf.put("b", "B");
  cf.exportSst(file);
  db.put("a", "old");
  db.flush();
  db.put("c", "preserve");
  const view = db.snapshot();
  const conflict = db.beginTransaction(),
    separate = db.beginTransaction();
  conflict.getForUpdate("b");
  db.ingestExternalFile(file);
  assert.equal(db.stats().walBytes, 0);
  assert.equal(db.latestSequenceNumber, view.sequence + 2n);
  assert.equal(view.get("a").toString(), "old");
  assert.equal(view.get("b"), undefined);
  assert.throws(() => conflict.commit(), { code: "Conflict" });
  separate.put("d", "separate").commit();
  db.close();
  assert.deepEqual(pairs(open().iterator()), [
    ["a", "from-file"],
    ["b", "B"],
    ["c", "preserve"],
    ["d", "separate"],
  ]);
});
