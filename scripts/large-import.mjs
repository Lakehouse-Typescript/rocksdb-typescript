import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { RocksDB, writeSstFile } from "rocksdb-typescript";

const count = 100000;
const root = mkdtempSync(join(tmpdir(), "rocksdb-large-"));
const directory = join(root, "store");
const source = join(root, "source.sst");

function* items() {
  const key = Buffer.alloc(4),
    value = Buffer.alloc(1024, 0x7f);
  for (let i = 0; i < count; i++) {
    key.writeUInt32BE(i);
    value.writeUInt32LE(i);
    yield [key, value];
  }
}

try {
  writeSstFile(source, items());
  const db = RocksDB.open(directory);
  try {
    db.ingestExternalFile(source);
    assert.equal(db.latestSequenceNumber, BigInt(count));
    assert.equal(db.stats().memTableBytes, 0);
  } finally {
    db.close();
  }
  const reader = RocksDB.open(directory, {
    readOnly: true,
    blockCacheSize: 262144,
  });
  try {
    reader.verifyChecksum();
    let n = 0;
    const expected = Buffer.alloc(1024, 0x7f);
    for (const [key, value] of reader.iterator({ reverse: true })) {
      expected.writeUInt32LE(count - n - 1);
      assert.equal(key.readUInt32BE(), count - n - 1);
      assert.ok(value.equals(expected));
      n++;
    }
    assert.equal(n, count);
    console.log(
      "Verified",
      n,
      "rows from",
      statSync(source).size,
      "SST bytes after reopening.",
    );
  } finally {
    reader.close();
  }
} finally {
  rmSync(root, { recursive: true, force: true });
}
