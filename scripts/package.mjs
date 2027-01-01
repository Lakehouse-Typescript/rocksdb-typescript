import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const root = mkdtempSync(join(tmpdir(), "rocksdb-consumer-"));
const run = (cmd, args) =>
  execFileSync(cmd, args, { cwd: root, encoding: "utf8" });
try {
  const [archive] = JSON.parse(
    execFileSync(
      "npm",
      ["pack", "--ignore-scripts", "--json", "--pack-destination", root],
      { encoding: "utf8" },
    ),
  );
  assert.ok(
    archive.files.every(({ path }) =>
      /^(dist\/|examples\/|README.md$|FEATURES.md$|GUIDE.md$|LICENSE$|package.json$)/.test(
        path,
      ),
    ),
  );
  assert.ok(archive.files.some(({ path }) => path === "LICENSE"));
  writeFileSync(
    join(root, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  run("npm", [
    "install",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    "--prefer-offline",
    "./" + archive.filename,
    "@types/node@>=22",
  ]);
  writeFileSync(
    join(root, "consumer.mts"),
    `
import assert from "node:assert/strict";
import { RocksDB, WriteBatch, type Entry, type ReadOptions, type OpenOptions } from "rocksdb-typescript";
import { RocksDBError } from "rocksdb-typescript/errors";
const options: OpenOptions = { sync: true, blockSize: 512 };
{
  using db = RocksDB.open("./data",options);
  const cf = db.createColumnFamily("metadata");
  db.write(new WriteBatch().put("x","42").put("y",new Uint8Array([0,1]),cf));
  using snapshot = db.snapshot();
  const read: ReadOptions = { snapshot, columnFamily:cf };
  const value: Buffer | undefined = db.get("y",read);
  assert.deepEqual(value,Buffer.of(0,1));
  const rows: Entry[] = [...snapshot.iterator()];
  assert.equal(rows[0][1].toString(),"42");
  using tx = db.beginTransaction();
  tx.put("x","43").commit();
  db.compactRange();
  assert.throws(()=>db.columnFamily("missing"),RocksDBError);
}
`,
  );
  run(resolve("node_modules/.bin/tsc"), [
    "--strict",
    "--module",
    "NodeNext",
    "--target",
    "ES2023",
    "--types",
    "node",
    "consumer.mts",
  ]);
  run(process.execPath, ["consumer.mjs"]);
  const example = run(process.execPath, [
    "node_modules/rocksdb-typescript/examples/orders.mjs",
  ]);
  assert.match(example, /order:1 Rome/);
  assert.match(example, /Moved order 1 from Oslo/);
  for (const name of ["rocksdb-ts", "rocksdb-typescript"]) {
    const output = run(join(root, "node_modules", ".bin", name), [
      "--db=./data",
      "get",
      "x",
    ]);
    assert.equal(output, "43\n");
  }
  console.log(
    "Packed declarations, ESM imports, on-disk writes and both installed commands passed.",
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
