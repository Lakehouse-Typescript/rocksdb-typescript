import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { RocksDB } from "../dist/index.js";

const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const create = "--create_if_missing";

function run(...args) {
  const child = spawnSync(process.execPath, [cli, ...args], {
    encoding: "utf8",
    timeout: 30_000,
  });
  if (child.error) throw child.error;
  return child;
}

function ok(...args) {
  const child = run(...args);
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stderr, "");
  return child.stdout;
}

function fails(pattern, ...args) {
  const child = run(...args);
  assert.equal(child.status, 1, child.stdout);
  assert.equal(child.stdout, "");
  assert.match(child.stderr, pattern);
  assert.doesNotMatch(child.stderr, /\n\s+at /);
}

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), "rocksdb-cli-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const path = join(root, "db with spaces");
  return { root, path, db: `--db=${path}` };
}

test("CLI validates input before creating a database", (t) => {
  const { db, path } = fixture(t);
  assert.match(ok("--help"), /rocksdb-ts --db=DIR/);
  assert.match(ok("--version"), /^\d+\.\d+\.\d+/);
  fails(/--db/, "get", "key");
  fails(/Unknown command/, db, create, "pus");
  fails(/expects 2 arguments/, db, create, "put", "key");
  fails(/key-value pairs/, db, create, "batchput", "key", "value", "odd");
  fails(
    /hex input/,
    db,
    create,
    "batchput",
    "--hex",
    "0x01",
    "0x02",
    "0x03",
    "0x4",
  );
  fails(/hex input/, db, create, "put", "--key_hex", "0xzz", "abc");
  fails(/--max_keys/, db, "scan", "--max_keys=-1");
  fails(/scan command/, db, create, "put", "k", "v", "--to=z");
  fails(/does not exist/i, db, "put", "k", "v");
  fails(/does not exist/i, db, "get", "k");
  assert.equal(existsSync(path), false);
});

test("CLI reads alongside another reader and respects the writer lock", (t) => {
  const { db, path } = fixture(t);
  const writer = RocksDB.open(path);
  try {
    writer.put("key", "original");
    fails(/locked/i, db, "get", "key");
  } finally {
    writer.close();
  }
  const reader = RocksDB.open(path, { readOnly: true });
  try {
    assert.equal(ok(db, "get", "key"), "original\n");
    fails(/locked/i, db, "put", "key", "replacement");
  } finally {
    reader.close();
  }
  assert.equal(ok(db, "put", "key", "replacement"), "OK\n");
});

test("CLI preserves request order and uses half-open scan and delete ranges", (t) => {
  const { db } = fixture(t);
  assert.equal(
    ok(db, create, "batchput", "c", "3", "a", "1", "b", "2", "d", "4"),
    "OK\n",
  );
  assert.equal(
    ok(db, "multiget", "b", "?", "a", "b"),
    "b ==> 2\nKey not found: ?\na ==> 1\nb ==> 2\n",
  );
  assert.equal(ok(db, "scan", "--from=b", "--to=d"), "b ==> 2\nc ==> 3\n");
  assert.equal(
    ok(db, "scan", "--reverse", "--no_value", "--max_keys=2"),
    "d\nc\n",
  );
  assert.equal(ok(db, "scan", "--max_keys=0"), "");
  assert.equal(ok(db, "delete_range", "b", "d"), "OK\n");
  assert.equal(ok(db, "delete", "a"), "OK\n");
  assert.equal(ok(db, "get", "a"), "Key not found\n");
  assert.equal(ok(db, "scan"), "d ==> 4\n");
});

test("CLI handles empty bytes, binary bounds, UTF-8 and literal flags", (t) => {
  const { db } = fixture(t);
  assert.equal(
    ok(db, create, "--hex", "batchput", "0xff", "0x00ff", "0x", "0x"),
    "OK\n",
  );
  assert.equal(ok(db, "--hex", "scan"), "0x ==> 0x\n0xFF ==> 0x00FF\n");
  assert.equal(ok(db, "--hex", "scan", "--from=0xff"), "0xFF ==> 0x00FF\n");
  assert.equal(ok(db, "--key_hex", "put", "0x0001", "café"), "OK\n");
  assert.equal(ok(db, "--key_hex", "get", "0x0001"), "café\n");
  assert.equal(
    ok(db, "--key_hex", "scan", "--prefix=0x00"),
    "0x0001 ==> café\n",
  );
  assert.equal(ok(db, "put", "--value_hex", "--", "--key", "0xf0"), "OK\n");
  assert.equal(ok(db, "--value_hex", "get", "--", "--key"), "0xF0\n");
});

test("CLI isolates families, checkpoints and SST files across processes", (t) => {
  const { db, root } = fixture(t);
  const family = "--column_family=labels";
  const snapshot = join(root, "snapshot");
  const table = join(root, "labels.sst");
  assert.equal(ok(db, create, "create_column_family", "labels"), "OK\n");
  assert.equal(ok(db, "list_column_families"), "default\nlabels\n");
  assert.equal(ok(db, family, "batchput", "a", "blue"), "OK\n");
  assert.equal(ok(db, "get", "a"), "Key not found\n");
  assert.equal(ok(db, "checkpoint", snapshot), "OK\n");
  fails(/exists/i, db, "checkpoint", snapshot);
  assert.equal(ok(db, family, "export_sst", table), "OK\n");
  assert.equal(ok(db, "drop_column_family", "labels"), "OK\n");
  fails(/column family/i, db, family, "put", "a", "red");
  assert.equal(ok(db, "list_column_families"), "default\n");
  assert.equal(ok("--db", snapshot, family, "get", "a"), "blue\n");
  assert.equal(ok(db, "ingest", table), "OK\n");
  assert.equal(ok(db, "get", "a"), "blue\n");
});

test("CLI flushes and verifies on-disk data and exports a native database", (t) => {
  const { db, root } = fixture(t);
  assert.equal(ok(db, create, "put", "name", "Alice"), "OK\n");
  for (const command of ["flush", "compact", "verify"]) {
    assert.equal(ok(db, command), "OK\n");
  }
  const stats = JSON.parse(ok(db, "stats"));
  assert.equal(stats.sequence, "1");
  assert.equal(stats.tableFiles, 1);
  const destination = join(root, "native");
  assert.equal(ok(db, "export_native", destination), "OK\n");
  assert.match(
    readFileSync(join(destination, "CURRENT"), "utf8"),
    /^MANIFEST-\d+\n$/,
  );
});

test("CLI reports checksum errors and preserves the damaged file", (t) => {
  const { db, path } = fixture(t);
  ok(db, create, "put", "key", "value");
  ok(db, "flush");
  const file = readdirSync(path).find(
    (name) => name.endsWith(".rts") && name !== "MANIFEST.rts",
  );
  assert.ok(file);
  const table = join(path, file);
  const data = readFileSync(table);
  data[0] ^= 1;
  writeFileSync(table, data);
  fails(/checksum/i, db, "verify");
  assert.deepEqual(readFileSync(table), data);
});
