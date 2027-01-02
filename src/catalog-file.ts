import { randomUUID } from "node:crypto";
import { readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { syncDir } from "./files.js";
import { join } from "node:path";
import { crc32c } from "./coding.js";
import { integrity, RocksDBError } from "./common.js";
import type { FileMeta } from "./table.js";

export interface FamilyMeta {
  id: number;
  name: string;
  tables: FileMeta[];
}

interface Catalog {
  version: 1;
  sequence: string;
  nextId: number;
  wal: string;
  families: FamilyMeta[];
}

export const CATALOG = "MANIFEST.rts";

export const owned = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\.(?:wal|rts|tmp)$/;

export const uint32 = (value: number) =>
  Number.isInteger(value) && value >= 0 && value <= 0xffffffff;

export const validName = (name: string) =>
  typeof name === "string" &&
  name.length > 0 &&
  Buffer.from(name).toString() === name &&
  !name.includes("\0");

export function readCatalog(path: string): Catalog {
  const buffer = readFileSync(join(path, CATALOG));
  const data = buffer.subarray(4);
  integrity(
    buffer.length > 4 && crc32c(data) === buffer.readUInt32LE(),
    "Manifest checksum mismatch",
  );
  let m: Catalog;
  try {
    m = JSON.parse(data.toString());
  } catch {
    throw new RocksDBError("Corruption", "Invalid manifest JSON");
  }
  integrity(
    m &&
      m.version === 1 &&
      typeof m.sequence === "string" &&
      /^(0|[1-9]\d{0,16})$/.test(m.sequence) &&
      BigInt(m.sequence) < 1n << 56n &&
      Number.isSafeInteger(m.nextId) &&
      m.nextId <= 0x100000000 &&
      Array.isArray(m.families),
    "Invalid manifest header",
  );
  integrity(
    typeof m.wal === "string" && owned.test(m.wal) && m.wal.endsWith(".wal"),
    "Invalid WAL name",
  );
  const ids = new Set<number>(),
    names = new Set<string>(),
    files = new Set<string>();
  for (const family of m.families) {
    integrity(
      family &&
        uint32(family.id) &&
        family.id < m.nextId &&
        validName(family.name) &&
        Array.isArray(family.tables) &&
        !ids.has(family.id) &&
        !names.has(family.name) &&
        (family.id === 0) === (family.name === "default"),
      "Invalid column family",
    );
    ids.add(family.id);
    names.add(family.name);
    let level = 0;
    for (const table of family.tables) {
      integrity(
        table &&
          typeof table.file === "string" &&
          owned.test(table.file) &&
          table.file.endsWith(".rts") &&
          !files.has(table.file) &&
          Number.isSafeInteger(table.size) &&
          table.size > 0 &&
          uint32(table.level) &&
          table.level >= level &&
          uint32(table.indexCrc),
        "Invalid table metadata",
      );
      files.add(table.file);
      level = table.level;
    }
  }
  integrity(ids.has(0), "Default column family missing");
  return m;
}

export function publish(path: string, catalog: Catalog) {
  const data = Buffer.from(JSON.stringify(catalog));
  const checksum = Buffer.alloc(4);
  checksum.writeUInt32LE(crc32c(data));
  const temp = join(path, randomUUID() + ".tmp");
  writeFileSync(temp, Buffer.concat([checksum, data]), {
    flag: "wx",
    flush: true,
  });
  // Persist all new directory entries before the manifest can reference them.
  syncDir(path);
  renameSync(temp, join(path, CATALOG));
}

export function removeObsolete(path: string) {
  // Unreferenced files can also be reclaimed on the next writable open.
  try {
    unlinkSync(path);
  } catch {}
}
