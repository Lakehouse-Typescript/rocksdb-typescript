import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";
import { RocksDB, WriteBatch, writeSstFile } from "../dist/index.js";

const families = ["default", "audit"];
const points = [
  "write-ack",
  "write-header",
  "write-fragment",
  "write-last-byte",
  "write-before-sync",
  "write-after-sync",
  ...["flush", "compact", "ingest"].flatMap((operation) =>
    ["table", "before-rename", "after-rename", "cleanup", "done"].map(
      (step) => `${operation}-${step}`,
    ),
  ),
];

function payload(i, name) {
  // Each batch spans several 32 KiB WAL blocks, with records in both families.
  return Buffer.alloc(name === "audit" ? 40_000 : 36_000, `${name}/${i}\0`);
}

function write(db, i) {
  const batch = new WriteBatch();
  for (const name of families) {
    batch
      .put(`record/${i}`, payload(i, name), name)
      .delete(`current/${i - 1}`, name)
      .put(`current/${i}`, String(i), name);
  }
  db.write(batch, { sync: true });
}

function crash() {
  process.kill(process.pid, "SIGKILL");
}

// Install these hooks only in the child, after the acknowledged writes.
function arm(point) {
  const { writeSync, fsyncSync, renameSync, unlinkSync } = fs;
  fs.writeSync = (fd, data, offset, size) => {
    let cut;
    if (point === "write-header") cut = 3;
    if (point === "write-fragment") cut = 50_000;
    if (point === "write-last-byte") cut = size - 1;
    if (point.endsWith("-table")) cut = Math.floor(size / 2);
    if (cut !== undefined) {
      assert.ok(cut > 0 && cut < size);
      assert.equal(writeSync(fd, data, offset, cut), cut);
      crash();
    }
    return writeSync(fd, data, offset, size);
  };
  fs.fsyncSync = (fd) => {
    if (point === "write-before-sync") crash();
    fsyncSync(fd);
    if (point === "write-after-sync") crash();
  };
  fs.renameSync = (src, dst) => {
    const manifest = basename(dst) === "MANIFEST.rts";
    if (manifest && point.endsWith("-before-rename")) crash();
    renameSync(src, dst);
    if (manifest && point.endsWith("-after-rename")) crash();
  };
  fs.unlinkSync = (path) => {
    unlinkSync(path);
    if (point.endsWith("-cleanup") && path.endsWith(".wal")) crash();
  };
  syncBuiltinESMExports();
}

function worker(path, point, count) {
  const db = RocksDB.open(path, { errorIfExists: true });
  db.createColumnFamily("audit");
  for (let i = 1; i <= count; i++) {
    write(db, i);
    fs.writeSync(1, `${i}\n`);
    if (i === 1 || i === 2) db.flush();
  }
  if (point === "write-ack") crash();
  if (point.startsWith("ingest-")) {
    writeSstFile(path + ".sst", [
      ["bulk/a", payload(11, "default")],
      ["bulk/b", payload(12, "default")],
    ]);
  }
  arm(point);
  if (point.startsWith("write-")) write(db, count + 1);
  if (point.startsWith("flush-")) db.flush();
  if (point.startsWith("compact-")) db.compactRange();
  if (point.startsWith("ingest-")) db.ingestExternalFile(path + ".sst");
  if (point.endsWith("-done")) crash();
  assert.fail(`Crash point was never reached: ${point}`);
}

function check(db, count, ingested) {
  db.verifyChecksum();
  assert.equal(db.latestSequenceNumber, BigInt(count * 6 + (ingested ? 2 : 0)));
  assert.deepEqual(db.listColumnFamilies(), families);
  for (const name of families) {
    const cf = db.columnFamily(name);
    const records = new Map(
      [...cf.iterator()].map(([k, v]) => [k.toString(), v]),
    );
    if (ingested && name === "default") {
      assert.deepEqual(records.get("bulk/a"), payload(11, "default"));
      assert.deepEqual(records.get("bulk/b"), payload(12, "default"));
      records.delete("bulk/a");
      records.delete("bulk/b");
    }
    assert.equal(records.size, count + 1);
    assert.equal(records.get(`current/${count}`)?.toString(), String(count));
    for (let i = 1; i <= count; i++) {
      assert.ok(
        records.get(`record/${i}`)?.equals(payload(i, name)),
        `${name} lost batch ${i}`,
      );
    }
  }
}

function recover(path, point, count) {
  const child = spawnSync(
    process.execPath,
    [fileURLToPath(import.meta.url), "--worker", path, point, String(count)],
    { encoding: "utf8", timeout: 30_000 },
  );
  if (child.error) throw child.error;
  assert.equal(child.signal, "SIGKILL", child.stderr);
  const acks = child.stdout.trim().split("\n").map(Number);
  assert.deepEqual(
    acks,
    Array.from({ length: count }, (_, i) => i + 1),
  );

  const reader = RocksDB.open(path, { readOnly: true });
  const ingested = [
    "ingest-after-rename",
    "ingest-cleanup",
    "ingest-done",
  ].includes(point);
  let recovered = count;
  try {
    // A full write in the OS cache may survive even before its sync returns.
    // A synced batch must survive, and a torn batch must remain invisible.
    if (
      point === "write-after-sync" ||
      (point === "write-before-sync" && reader.has(`record/${count + 1}`))
    ) {
      recovered++;
    }
    check(reader, recovered, ingested);
  } finally {
    reader.close();
  }

  const writer = RocksDB.open(path, { createIfMissing: false });
  try {
    check(writer, recovered, ingested);
    write(writer, recovered + 1);
  } finally {
    writer.close();
  }
  const reopened = RocksDB.open(path, { readOnly: true });
  try {
    check(reopened, recovered + 1, ingested);
  } finally {
    reopened.close();
  }
}

if (process.argv[2] === "--worker") {
  worker(process.argv[3], process.argv[4], Number(process.argv[5]));
} else {
  const root = fs.mkdtempSync(join(tmpdir(), "rocksdb-crash-"));
  try {
    for (const [i, point] of points.entries()) {
      try {
        recover(join(root, point), point, 3 + (i % 5));
      } catch (cause) {
        throw new Error(`Recovery failed at ${point}`, { cause });
      }
    }
    console.log(
      `Passed ${points.length} SIGKILL recovery checks across writes, flushes, compactions and SST ingestion.`,
    );
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
}
