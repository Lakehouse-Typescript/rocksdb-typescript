import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { RocksDB } from "../dist/index.js";

export function fixture(t, options = {}) {
  const root = mkdtempSync(join(tmpdir(), "rts-"));
  const path = join(root, "db");
  const handles = [];
  function open(opts = {}, dir = path) {
    const db = RocksDB.open(dir, opts);
    handles.push(db);
    return db;
  }
  t.after(() => {
    for (const db of handles) db.close();
    rmSync(root, { recursive: true, force: true });
  });
  return { db: open(options), root, path, open };
}

export const pairs = (it) =>
  [...it].map(([k, v]) => [k.toString(), v.toString()]);
