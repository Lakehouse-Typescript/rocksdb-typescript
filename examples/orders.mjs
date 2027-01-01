// Run `npm run demo` from the repository root.

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { RocksDB, WriteBatch } from "rocksdb-typescript";

const root = mkdtempSync(join(tmpdir(), "orders-"));
try {
  const db = RocksDB.open(join(root, "shop"), { sync: true });
  try {
    const audit = db.createColumnFamily("audit");
    db.write(
      new WriteBatch()
        .put("order:2", "Paris")
        .put("order:1", "Oslo")
        .put("event:1", "Created two orders", audit),
    );

    const before = db.snapshot();
    try {
      const tx = db.beginTransaction();
      try {
        const from = tx.getForUpdate("order:1").toString();
        tx.put("order:1", "Rome");
        tx.put("event:2", "Moved order 1 from " + from, audit);
        tx.commit();
      } finally {
        tx.close();
      }
      console.log("Original destination", before.get("order:1").toString());
      for (const [key, value] of db.iterator({ prefix: "order:" })) {
        console.log(key.toString(), value.toString());
      }
    } finally {
      before.close();
    }
    db.checkpoint(join(root, "copy"));
  } finally {
    db.close();
  }

  const copy = RocksDB.open(join(root, "copy"), { readOnly: true });
  try {
    copy.verifyChecksum();
    console.log(copy.columnFamily("audit").getText("event:2"));
  } finally {
    copy.close();
  }
} finally {
  rmSync(root, { recursive: true, force: true });
}
