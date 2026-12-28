import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { RocksDB, WriteBatch } from "rocksdb-typescript";

const jar = process.env.ROCKSDB_JAR;
if (!jar) throw new Error("Set ROCKSDB_JAR to the path of a rocksdbjni JAR.");
const root = mkdtempSync(join(tmpdir(), "rocksdb-operations-"));
const families = ["default", "colors"];
let seed = 0x15797841;
function random(limit) {
  seed ^= seed << 13;
  seed ^= seed >>> 17;
  seed ^= seed << 5;
  return (seed >>> 0) % limit;
}
const keys = [
  Buffer.alloc(0),
  Buffer.from([0]),
  Buffer.from([0, 0]),
  Buffer.from([0, 255]),
  Buffer.from("é"),
  Buffer.from("東京"),
  Buffer.from([255]),
  Buffer.from([255, 255]),
  ...Array.from({ length: 80 }, (_, i) => Buffer.from([i * 3, i % 5])),
].sort(Buffer.compare);
const choose = () => keys[random(keys.length)];
function interval() {
  const lo = random(keys.length - 1);
  return [keys[lo], keys[lo + 1 + random(Math.min(keys.length - lo - 1, 13))]];
}

const encode = (value) =>
  value === undefined ? "!" : value.toString("base64");
const row = (key, value) => encode(key) + ":" + encode(value) + ",";
const commands = [];
const observations = [];
function command(...fields) {
  commands.push(
    fields.map((f) => (Buffer.isBuffer(f) ? encode(f) : f)).join("\t"),
  );
}
function query(db, family, snapshot, op, key, extra) {
  const options = { columnFamily: families[family], snapshot };
  command(op, family, Number(!!snapshot), key, extra);
  let result = "";
  if (op === "get") {
    result = encode(db.get(key, options));
  } else if (op.startsWith("seek")) {
    const it = db.iterator(options);
    try {
      it[op](key);
      for (let i = 0; it.valid(); i++) {
        result += row(it.key(), it.value());
        if (i === extra.length) break;
        if (extra[i] === "-") it.prev();
        else it.next();
      }
    } finally {
      it.close();
    }
  } else {
    const reverse = op.startsWith("reverse");
    for (const [k, v] of db.iterator({
      ...options,
      reverse,
      gte: key,
      lt: extra,
    })) {
      result += row(k, v);
    }
  }
  observations.push({ step: commands.length, result });
}
function observe(db, snapshot) {
  for (let family = 0; family < families.length; family++) {
    query(db, family, snapshot, "scan");
    query(db, family, snapshot, "reverse");
    const [start, end] = interval();
    query(db, family, snapshot, "range", start, end);
    query(db, family, snapshot, "reverseRange", start, end);
    const middle = Buffer.concat([choose(), Buffer.from([0])]);
    for (const target of [choose(), middle]) {
      query(db, family, snapshot, "get", target);
      query(db, family, snapshot, "seek", target, "++--+-");
      query(db, family, snapshot, "seekForPrev", target, "--++-+");
    }
  }
}
function write(db, ops) {
  const batch = new WriteBatch();
  for (const [op, family, ...fields] of ops) {
    command(op, family, ...fields);
    batch[op](...fields, families[family]);
  }
  command("write");
  db.write(batch);
}
function mutation() {
  const family = random(2);
  const roll = random(10);
  if (roll === 0) return ["deleteRange", family, ...interval()];
  if (roll < 3) return ["delete", family, choose()];
  return [
    "put",
    family,
    choose(),
    Buffer.from(Array.from({ length: random(18) }, () => random(256))),
  ];
}
function exercise() {
  const open = () =>
    RocksDB.open(join(root, "local"), {
      blockSize: 128,
      writeBufferSize: 1024,
      compactionTrigger: 3,
    });
  let db = open();
  try {
    db.createColumnFamily("colors");
    observe(db);
    write(db, [
      ["put", 0, keys[0], keys[1]],
      ["put", 0, keys[1], keys[2]],
      ["put", 1, keys[1], keys[0]],
      ["deleteRange", 0, keys[0], keys[2]],
      ["put", 0, keys[0], keys[0]],
      ["put", 1, keys.at(-1), keys[0]],
    ]);
    for (let round = 0; round < 16; round++) {
      command("snapshot");
      const snapshot = db.snapshot();
      for (let batch = 0; batch < 12; batch++) {
        write(db, Array.from({ length: 1 + random(12) }, mutation));
        if (batch === 4) {
          command("flush");
          db.flush();
        }
        if (batch === 8) {
          command("compact");
          db.compactRange();
          db.verifyChecksum();
        }
        if (batch % 4 === 0 || batch === 11) {
          observe(db);
          observe(db, snapshot);
        }
      }
      command("release");
      snapshot.close();
      command("reopen");
      db.close();
      db = open();
      observe(db);
    }
  } finally {
    db.close();
  }
}
try {
  exercise();
  const source = fileURLToPath(
    new URL("./OperationsReference.java", import.meta.url),
  );
  const output = execFileSync(
    "java",
    ["-cp", jar, source, join(root, "native")],
    {
      input: commands.join("\n") + "\n",
      encoding: "utf8",
      maxBuffer: 32 * 1024 * 1024,
      stdio: ["pipe", "pipe", "inherit"],
    },
  );
  const expected = output.replace(/\r?\n$/, "").split(/\r?\n/);
  assert.equal(expected.length, observations.length);
  for (const [i, { step, result }] of observations.entries()) {
    assert.equal(
      result,
      expected[i],
      `Operation ${step} differs: ${commands[step - 1]}`,
    );
  }
  console.log(
    `${observations.length} reads, scans and seeks match native RocksDB across ${commands.length} operations.`,
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
