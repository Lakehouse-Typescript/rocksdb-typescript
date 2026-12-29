import assert from "node:assert/strict";
import test from "node:test";
import { RocksDB, WriteBatch } from "rocksdb-typescript";
import { MemTable } from "../dist/ordered.js";
import { fixture } from "./fixture.mjs";

function key(i) {
  const bytes = Buffer.alloc(2);
  bytes.writeUInt16BE(i);
  return bytes;
}

const keys = (iterator) => [...iterator].map(([k]) => k.readUInt16BE());

test("small edits reuse the ordered index and keep prior generations stable", (t) => {
  const table = new MemTable();
  for (let i = 0; i < 4096; i++) {
    const k = key((i * 1453) % 4096);
    table.put({ key: k, value: k });
  }
  const initial = table.freeze();
  const reads = ["keys", "values", Symbol.iterator].map((method) =>
    t.mock.method(table.rows, method),
  );
  for (let i = 0; i < 500; i++) table.put({ key: key(255), value: key(i) });
  table.remove(key(256));
  table.put({ key: key(4096), value: null });
  const middle = table.freeze();
  table.put({ key: key(256), value: key(3) });
  table.remove(key(4096));
  const last = table.freeze();
  assert.deepEqual(initial.get(key(255)), key(255));
  assert.deepEqual(initial.get(key(256)), key(256));
  assert.deepEqual(middle.get(key(255)), key(499));
  assert.equal(middle.get(key(256)), undefined);
  assert.equal(middle.get(key(4096)), null);
  assert.deepEqual(last.get(key(256)), key(3));
  assert.equal(last.get(key(4096)), undefined);
  for (const read of reads) assert.equal(read.mock.callCount(), 0);
});

test("incremental splits and joins preserve byte order, bounds and pinned iterators", (t) => {
  const db = RocksDB.open();
  t.after(() => db.close());
  const batch = new WriteBatch();
  const model = new Set();
  for (let i = 0; i < 2048; i++) {
    const n = ((i * 1453) % 2048) * 4;
    model.add(n);
    batch.put(key(n), key(n));
  }
  db.write(batch);
  const ordered = () => [...model].sort((a, b) => a - b);
  const original = ordered();
  const held = db.iterator();
  const tx = db.beginTransaction();
  for (let i = 0; i < 512; i++) {
    const n = 1024 + i;
    model.add(n);
    db.put(key(n), key(n));
    const it = db.iterator({ gte: key(n), limit: 1 });
    assert.deepEqual(keys(it), [n]);
  }
  const expanded = ordered();
  const snapshot = db.snapshot();
  const fromSnapshot = snapshot.iterator({ reverse: true });
  for (let i = 1024; i < 1536; i++) {
    db.delete(key(i));
    model.delete(i);
    const current = db.snapshot();
    assert.equal(current.get(key(i)), undefined);
    current.close();
  }
  assert.deepEqual(keys(db.iterator()), ordered());
  assert.deepEqual(keys(held), original);
  assert.deepEqual(keys(tx.iterator()), original);
  tx.rollback();
  assert.deepEqual(keys(snapshot.iterator()), expanded);
  snapshot.close();
  assert.deepEqual(keys(fromSnapshot), expanded.toReversed());
  for (const reverse of [false, true]) {
    for (const lo of [0, 255, 1020, 1535, 2047, 8192]) {
      const hi = lo + 1050;
      const expected = ordered().filter((n) => n > lo && n <= hi);
      const it = db.iterator({ gt: key(lo), lte: key(hi), reverse });
      assert.deepEqual(keys(it), reverse ? expected.reverse() : expected);
    }
  }
});

test("tombstones survive small updates, range overlays, compaction and reopen", (t) => {
  const { db, open } = fixture(t, {
    mergeOperator: (base, extra) =>
      Buffer.concat([base ?? Buffer.alloc(0), extra]),
  });
  const batch = new WriteBatch();
  for (let i = 0; i < 2048; i++) batch.put(key(i), "base");
  db.write(batch);
  db.flush();
  db.deleteRange(key(256), key(1536));
  const before = db.snapshot();
  const tx = db.beginTransaction();
  assert.equal(tx.getForUpdate(key(1024)), undefined);
  db.write(
    new WriteBatch()
      .put(key(1024), "temp")
      .deleteRange(key(1023), key(1025))
      .merge(key(1024), "new")
      .merge(key(1024), "!")
      .delete(key(1536)),
  );
  const window = { gte: key(255), lt: key(1538) };
  const captured = db.iterator(window);
  db.compactRange();
  assert.throws(() => tx.commit(), { code: "Conflict" });
  assert.deepEqual(keys(before.iterator(window)), [255, 1536, 1537]);
  assert.deepEqual(keys(captured), [255, 1024, 1537]);
  before.close();
  db.close();
  const copy = open();
  assert.equal(copy.getText(key(1024)), "new!");
  assert.deepEqual(
    keys(copy.iterator({ ...window, reverse: true })),
    [1537, 1024, 255],
  );
});
