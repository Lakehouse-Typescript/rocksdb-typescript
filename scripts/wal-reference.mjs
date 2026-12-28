import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { writeNativeCheckpoint } from "../dist/native.js";
import { decodeBatch, encodeBatch, frameRecord, readLog } from "../dist/wal.js";

const jar = process.env.ROCKSDB_JAR;
if (!jar) throw new Error("Set ROCKSDB_JAR to the path of a rocksdbjni JAR.");
const root = mkdtempSync(join(tmpdir(), "rocksdb-wal-"));
const empty = Buffer.alloc(0);
const binary = Buffer.from([0, 255]);
const key = (i) => {
  const result = Buffer.alloc(4);
  result.writeUInt32BE(i);
  return result;
};
try {
  writeNativeCheckpoint(join(root, "empty"), [
    { id: 0, name: "default", entries: [] },
  ]);
  const entries = Array.from({ length: 5000 }, (_, i) => [
    key(i),
    key(5000 - i),
  ]);
  writeNativeCheckpoint(join(root, "export"), [
    { id: 0, name: "default", entries: [[empty, empty], ...entries] },
    { id: 321, name: "labels-東京", entries: [[binary, Buffer.alloc(100000)]] },
    { id: 512, name: "empty", entries: [] },
  ]);
  const source = fileURLToPath(new URL("./WalReference.java", import.meta.url));
  execFileSync("java", ["-cp", jar, source, root], { stdio: "inherit" });
  const file = readFileSync(join(root, "native.log"));
  const { records, validBytes } = readLog(file);
  assert.equal(validBytes, file.length);
  assert.equal(records.length, 1);
  const expected = [
    { cf: 0, key: binary, value: Buffer.alloc(90000) },
    { cf: 0, key: empty, value: null },
    { cf: 321, key: empty, value: binary },
    { cf: 321, key: binary, value: null },
  ];
  assert.deepEqual(decodeBatch(records[0]), {
    sequence: 5003n,
    mutations: expected,
  });
  assert.deepEqual(frameRecord(encodeBatch(5003n, expected), 0), file);
  console.log(
    "Native checkpoint replay, flush, reopen and byte-for-byte WAL comparison passed.",
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
