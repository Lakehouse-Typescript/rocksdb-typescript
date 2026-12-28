import { randomUUID } from "node:crypto";
import { closeSync, fsyncSync, openSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { check } from "./common.js";
import { publishCheckpoint } from "./files.js";
import { varint } from "./coding.js";
import { encodeBatch, frameRecord, type Mutation } from "./wal.js";

type Family = {
  id: number;
  name: string;
  entries: Iterable<readonly [Buffer, Buffer]>;
};

function prefixed(value: string): Buffer {
  const bytes = Buffer.from(value);
  return Buffer.concat([varint(bytes.length), bytes]);
}

function manifest(dbId: string, families: readonly Family[]): Buffer {
  const ids = new Set<number>();
  const names = new Set<string>();
  let maxId = 0;
  for (const { id, name } of families) {
    check(
      Number.isInteger(id) && id >= 0 && id <= 0xffffffff,
      "Invalid column family ID",
    );
    check(
      (id === 0) === (name === "default"),
      "The default family must use ID zero",
    );
    check(!ids.has(id) && !names.has(name), "Duplicate column family");
    ids.add(id);
    names.add(name);
    maxId = Math.max(maxId, id);
  }
  check(ids.has(0), "A native checkpoint requires the default family");

  // VersionEdit tags from db/version_edit.h. Native recovery replays file 2
  // from sequence 1, then allocates fresh file numbers for its own tables.
  const header = Buffer.concat([
    varint(8193),
    prefixed(dbId),
    varint(1),
    prefixed("leveldb.BytewiseComparator"),
    varint(2),
    varint(2), // log number
    varint(3),
    varint(3), // next file number
    varint(4),
    varint(0), // last flushed sequence
    varint(203),
    varint(maxId),
  ]);
  const records = [frameRecord(header, 0)];
  let offset = records[0]!.length;
  for (const { id, name } of families) {
    if (id === 0) continue;
    const addFamily = Buffer.concat([
      varint(2),
      varint(2),
      varint(200),
      varint(id),
      varint(201),
      prefixed(name),
    ]);
    const record = frameRecord(addFamily, offset);
    records.push(record);
    offset += record.length;
  }
  return Buffer.concat(records);
}

function writeWal(path: string, families: readonly Family[]): void {
  const fd = openSync(path, "wx");
  try {
    let sequence = 1n;
    let offset = 0;
    let size = 0;
    const pending: Mutation[] = [];
    function flush(): void {
      if (!pending.length) return;
      const record = frameRecord(encodeBatch(sequence, pending), offset);
      writeFileSync(fd, record);
      sequence += BigInt(pending.length);
      offset += record.length;
      pending.length = 0;
      size = 0;
    }
    for (const { id: cf, entries } of families) {
      for (const [key, value] of entries) {
        pending.push({ cf, key, value });
        size += key.length + value.length;
        if (pending.length >= 4096 || size >= 1024 * 1024) flush();
      }
    }
    flush();
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

export function writeNativeCheckpoint(
  path: string,
  families: Iterable<Family>,
): void {
  publishCheckpoint(path, (stage) => {
    const dbId = randomUUID();
    const snapshot = Array.from(families);
    const descriptor = manifest(dbId, snapshot);
    writeWal(join(stage, "000002.log"), snapshot);
    writeFileSync(join(stage, "IDENTITY"), dbId, { flush: true });
    writeFileSync(join(stage, "MANIFEST-000001"), descriptor, { flush: true });
    writeFileSync(join(stage, "CURRENT"), "MANIFEST-000001\n", { flush: true });
  });
}
