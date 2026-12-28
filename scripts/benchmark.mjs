import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { RocksDB, WriteBatch } from "rocksdb-typescript";

const count = Number(process.argv[2] ?? 50000);
assert.ok(Number.isSafeInteger(count) && count > 0 && count <= 0xffffffff);
const key = (index) => {
  const k = Buffer.allocUnsafe(4);
  k.writeUInt32BE(index);
  return k;
};
function measure(name, fn) {
  const start = performance.now();
  fn();
  const ms = performance.now() - start;
  console.log(
    name.padEnd(20),
    ms.toFixed(1).padStart(9),
    "ms",
    Math.round((count * 1000) / ms)
      .toLocaleString("en-US")
      .padStart(12),
    "rows/s",
  );
}
const path = mkdtempSync(join(tmpdir(), "rocksdb-bench-"));
const data = Buffer.alloc(128, 42);
let db = RocksDB.open(path);
try {
  console.log(
    process.version,
    process.platform,
    process.arch,
    count,
    "keys, 128-byte values",
  );
  measure("write + sync", () => {
    const batch = new WriteBatch();
    for (let i = 0; i < count; i++) {
      batch.put(key(i), data);
      if (batch.count === 256 || i === count - 1) {
        db.write(batch);
        batch.clear();
      }
    }
    db.syncWAL();
  });
  measure("compact", () => db.compactRange());
  db.close();
  db = RocksDB.open(path, { readOnly: true });
  let seed = 123;
  measure("random reads", () => {
    for (let i = 0; i < count; i++) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      assert.ok(db.get(key(seed % count))?.equals(data));
    }
  });
  measure("ordered scan", () => {
    let seen = 0;
    for (const [k, v] of db.iterator()) {
      assert.equal(k.readUInt32BE(), seen++);
      assert.ok(v.equals(data));
    }
    assert.equal(seen, count);
  });
  db.verifyChecksum();
  console.log(db.stats());
} finally {
  db.close();
  rmSync(path, { recursive: true, force: true });
}
