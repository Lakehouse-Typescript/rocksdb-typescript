import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { RocksDB, readSstFile, writeSstFile } from "rocksdb-typescript";

const jar = process.env.ROCKSDB_JAR;
if (!jar) throw new Error("Set ROCKSDB_JAR to the path of a rocksdbjni JAR.");
const root = mkdtempSync(join(tmpdir(), "rocksdb-sst-"));
try {
  const entries = Array.from({ length: 2048 }, (_, i) => {
    const key = Buffer.alloc(i ? 5 : 0, 0xff);
    if (i) key.writeUInt32BE(i, 1);
    return [key, Buffer.alloc(i % 257, i)];
  });
  writeSstFile(join(root, "typescript.sst"), entries);
  const source = fileURLToPath(new URL("./SstReference.java", import.meta.url));
  execFileSync("java", ["-cp", jar, source, root], { stdio: "inherit" });
  const names = ["default", "v0", "v1", "v2", "v3", "v4", "v5"];
  if (existsSync(join(root, "v6.sst"))) names.push("v6");
  for (const name of names) {
    const file = join(root, name + ".sst");
    assert.deepEqual([...readSstFile(file)], entries);
    const db = RocksDB.open(join(root, "imported"));
    try {
      db.put(entries[10][0], "replace");
      db.ingestExternalFile(file);
      db.verifyChecksum();
      assert.deepEqual([...db.iterator()], entries);
    } finally {
      db.close();
    }
    const broken = readFileSync(file);
    broken[0] ^= 1;
    writeFileSync(file, broken);
    assert.throws(() => [...readSstFile(file)], { code: "Corruption" });
  }
  assert.throws(() => [...readSstFile(join(root, "delete.sst"))], {
    code: "NotSupported",
  });
  console.log(
    `Native SST ingestion, checksums, point reads, scan and ${names.length} native file imports passed.`,
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
