import test from "node:test";
import assert from "node:assert/strict";
import { WriteBatch } from "rocksdb-typescript";
import { fixture } from "./fixture.mjs";

test("seeded model agrees after ordered batches, compactions, snapshots and reopens", (t) => {
  const options = {
    writeBufferSize: 4096,
    blockSize: 102,
    blockCacheSize: 511,
    compactionTrigger: 3,
    mergeOperator: (first, second) =>
      Buffer.concat([first ?? Buffer.alloc(0), second]),
  };
  const fx = fixture(t, options);
  let db = fx.db;
  const names = ["default", "a", "b"];
  for (const name of names.slice(1)) db.createColumnFamily(name);
  const maps = names.map(() => new Map());
  let seed = 0x123456;
  const random = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed / 2 ** 32) * n);
  };
  const key = () => {
    const n = random(100);
    if (n === 0) return "";
    const part = Buffer.alloc(n % 4, n);
    return Buffer.concat([Buffer.of(n % 3 ? 0 : 255), part]).toString("hex");
  };
  const bytes = (k) => Buffer.from(k, "hex");
  const sorted = (map) =>
    [...map.keys()].sort().map((k) => [bytes(k), map.get(k)]);
  function compare(view, name, map) {
    const all = sorted(map);
    assert.deepEqual([...view.iterator({ columnFamily: name })], all);
    const [lo, hi] = [key(), key()].sort().map(bytes);
    const prefix = lo.subarray(0, random(lo.length + 1));
    const reverse = random(2) === 1,
      limit = random(17);
    const range = all.filter(
      ([k]) =>
        k.compare(lo) > 0 &&
        k.compare(hi) <= 0 &&
        k.subarray(0, prefix.length).equals(prefix),
    );
    assert.deepEqual(
      [
        ...view.iterator({
          columnFamily: name,
          gt: lo,
          lte: hi,
          limit,
          reverse,
          prefix,
        }),
      ],
      (reverse ? range.reverse() : range).slice(0, limit),
    );
  }
  for (let round = 0; round < 30; round++) {
    const before = maps.map((map) => new Map(map));
    const snapshot = db.snapshot();
    for (let i = 0; i < 13; i++) {
      const batch = new WriteBatch();
      for (let j = 0; j < 9; j++) {
        const f = random(3),
          map = maps[f],
          name = names[f];
        const k = key(),
          val = Buffer.alloc(random(47), random(256));
        switch (random(10)) {
          case 0: {
            const [start, end] = [k, key()].sort();
            batch.deleteRange(bytes(start), bytes(end), name);
            for (const id of map.keys())
              if (start <= id && id < end) map.delete(id);
            break;
          }
          case 1:
          case 2:
            batch.delete(bytes(k), name);
            map.delete(k);
            break;
          case 3:
          case 4:
            batch.merge(bytes(k), val, name);
            map.set(k, Buffer.concat([map.get(k) ?? Buffer.alloc(0), val]));
            break;
          default:
            batch.put(bytes(k), val, name);
            map.set(k, val);
        }
      }
      db.write(batch);
    }
    if (round % 4 === 0) db.compactRange();
    if (round % 2 === 0) db.flush();
    for (const [i, name] of names.entries()) {
      compare(snapshot, name, before[i]);
      compare(db, name, maps[i]);
      const keys = Array.from({ length: 24 }, key);
      assert.deepEqual(
        db.multiGet(keys.map(bytes), { columnFamily: name }),
        keys.map((k) => maps[i].get(k)),
      );
    }
    snapshot.close();
    if (round % 5 === 0) {
      db.close();
      db = fx.open({ ...options, compactionTrigger: 2 + random(5) });
      db.verifyChecksum();
      for (const [i, name] of names.entries()) compare(db, name, maps[i]);
    }
  }
});
