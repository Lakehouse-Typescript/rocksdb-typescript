import assert from "node:assert/strict";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { crc32c, maskCrc, readVarint, varint } from "../dist/coding.js";
import { writeNativeCheckpoint } from "../dist/native.js";
import { decodeBatch, encodeBatch, frameRecord, readLog } from "../dist/wal.js";

const corruption = { code: "Corruption" };
const invalid = { code: "InvalidArgument" };
const block = 32768;
const empty = Buffer.alloc(0);
const mutations = [
  { cf: 0, key: empty, value: Buffer.from([0, 255]) },
  { cf: 0, key: Buffer.from("abc"), value: null },
  { cf: 321, key: Buffer.from("π"), value: empty },
  { cf: 321, key: empty, value: null },
];

test("CRC32C, masking and bounded unsigned varints", () => {
  const crc = crc32c(Buffer.from("123456789"));
  assert.equal(crc, 0xe3069283);
  assert.equal(maskCrc(crc), 0xc78ab0e5);
  assert.equal(crc32c(empty), 0);
  for (const n of [
    0,
    1,
    127,
    128,
    16383,
    16384,
    0xffffffff,
    2 ** 42,
    Number.MAX_SAFE_INTEGER,
  ]) {
    const cursor = { offset: 0 };
    const encoded = varint(n);
    assert.equal(readVarint(encoded, cursor), n);
    assert.equal(cursor.offset, encoded.length);
    assert.throws(
      () => readVarint(encoded, { offset: 0 }, encoded.length - 1),
      corruption,
    );
  }
  assert.throws(
    () => readVarint(Buffer.alloc(10, 255), { offset: 0 }),
    corruption,
  );
  for (const n of [-1, NaN, 1.1, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => varint(n), invalid);
  }
});

test("CRC32C matches the bitwise algorithm across unaligned blocks and tails", () => {
  const input = Uint8Array.from({ length: 280 }, (_, index) => index * 179);
  for (let size = 0; size <= 256; size++) {
    const start = size % 11;
    const data = input.subarray(start, start + size);
    let crc = 0xffffffff;
    for (const byte of data) {
      crc ^= byte;
      for (let bit = 0; bit < 8; bit++)
        crc = (crc >>> 1) ^ (crc & 1 ? 0x82f63b78 : 0);
    }
    assert.equal(crc32c(data), ~crc >>> 0);
  }
});

test("WriteBatch preserves the native wire order and binary values", () => {
  const expected = Buffer.from(
    "01000000000000000400000001000200ff000361626305c10202cf800004c10200",
    "hex",
  );
  assert.deepEqual(encodeBatch(1n, mutations), expected);
  assert.deepEqual(decodeBatch(expected), { sequence: 1n, mutations });
  const limits = [
    { cf: 0xffffffff, key: Buffer.alloc(16384), value: Buffer.alloc(128) },
  ];
  const max = (1n << 56n) - 1n;
  assert.deepEqual(decodeBatch(encodeBatch(max, limits)), {
    sequence: max,
    mutations: limits,
  });
  assert.throws(() => encodeBatch(max, mutations), invalid);
  assert.throws(() => encodeBatch(1n, [{ ...limits[0], cf: -1 }]), invalid);
});

test("WriteBatch rejects truncated records, inconsistent counts and unsupported tags", () => {
  const data = encodeBatch(1n, mutations);
  for (let n = 0; n < data.length; n++) {
    assert.throws(() => decodeBatch(data.subarray(0, n)), corruption);
  }
  data.writeUInt32LE(3, 8);
  assert.throws(() => decodeBatch(data), corruption);
  data[12] = 2;
  assert.throws(() => decodeBatch(data), { code: "NotSupported" });
  data.writeBigUInt64LE((1n << 56n) - 1n);
  assert.throws(() => decodeBatch(data), corruption);
  const oversizedId = Buffer.concat([
    encodeBatch(1n, []),
    Buffer.from([4]),
    varint(2 ** 32),
    Buffer.from([0]),
  ]);
  oversizedId.writeUInt32LE(1, 8);
  assert.throws(() => decodeBatch(oversizedId), corruption);
});

test("log records span block boundaries, including short trailers and empty FIRST fragments", () => {
  assert.deepEqual(
    frameRecord(Buffer.from("abc"), 0),
    Buffer.from("f270e89d030001616263", "hex"),
  );
  assert.throws(() => frameRecord(empty, -1), invalid);
  for (let space = 0; space <= 9; space++) {
    const first = Buffer.alloc(block - 7 - space, 0x7f);
    const start = frameRecord(first, 0);
    const second = Buffer.alloc(block * 2 + 1, 0xff);
    const next = frameRecord(second, start.length);
    if (space === 7) {
      assert.equal(next[6], 2);
      assert.equal(next.readUInt16LE(4), 0);
    } else if (space < 7)
      assert.deepEqual(next.subarray(0, space), Buffer.alloc(space));
    const log = Buffer.concat([
      start,
      next,
      frameRecord(empty, start.length + next.length),
    ]);
    assert.deepEqual(readLog(log), {
      records: [first, second, empty],
      validBytes: log.length,
    });
  }
});

test("torn writes roll back to the last complete logical record before appending", () => {
  const committed = Buffer.alloc(block - 11);
  const start = frameRecord(committed, 0);
  const tail = frameRecord(Buffer.alloc(block * 2 + 15, 42), start.length);
  const log = Buffer.concat([start, tail]);
  for (const n of [
    1,
    4,
    5,
    10,
    11,
    block,
    block + 4,
    block * 2 + 12,
    tail.length - 1,
  ]) {
    const result = readLog(log.subarray(0, start.length + n));
    assert.deepEqual(result, {
      records: [committed],
      validBytes: start.length,
    });
    const retry = Buffer.from("retry");
    const recovered = Buffer.concat([
      log.subarray(0, result.validBytes),
      frameRecord(retry, result.validBytes),
    ]);
    assert.deepEqual(readLog(recovered).records, [committed, retry]);
  }
});

test("every cut in a small final append keeps just the preceding record", () => {
  const pending = encodeBatch(5n, mutations);
  for (const space of [0, 1, 6, 7, 8, 9, 20, 40, 41, 42]) {
    const committed = Buffer.alloc(block - 7 - space, 0xab);
    const start = frameRecord(committed, 0);
    const tail = frameRecord(pending, start.length);
    const log = Buffer.concat([start, tail]);
    for (let cut = start.length; cut < log.length; cut++) {
      const recovered = readLog(log.subarray(0, cut));
      assert.equal(recovered.validBytes, start.length);
      assert.deepEqual(recovered.records, [committed]);
    }
    assert.deepEqual(readLog(log).records, [committed, pending]);
  }
});

test("a damaged complete record fails recovery even at the end of a log", () => {
  const start = frameRecord(Buffer.alloc(block - 10), 0);
  const log = Buffer.concat([
    start,
    frameRecord(Buffer.alloc(block + 1), start.length),
  ]);
  for (const index of [0, 4, 6, start.length, block + 7, log.length - 1]) {
    const bad = Buffer.from(log);
    bad[index] ^= 0xff;
    assert.throws(() => readLog(bad), corruption);
  }
  assert.throws(() => readLog(log.subarray(block * 2)), /Out-of-order/);
  const fragment = log.subarray(block, block * 2);
  assert.throws(
    () => readLog(Buffer.concat([fragment, frameRecord(empty, block)])),
    /Out-of-order/,
  );
});

function destination(t) {
  const root = mkdtempSync(join(tmpdir(), "rocksdb-native-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return { root, path: join(root, "export") };
}

test("native export preserves sparse families and sequences across batches", (t) => {
  const { root, path } = destination(t);
  const entries = Array.from({ length: 4097 }, (_, i) => [
    Buffer.from(String(i)),
    empty,
  ]);
  writeNativeCheckpoint(path, [
    { id: 0, name: "default", entries },
    { id: 321, name: "π", entries: [[empty, Buffer.alloc(100000)]] },
  ]);
  assert.deepEqual(readdirSync(root), ["export"]);
  assert.equal(
    readFileSync(join(path, "CURRENT"), "utf8"),
    "MANIFEST-000001\n",
  );
  const edits = readLog(readFileSync(join(path, "MANIFEST-000001"))).records;
  assert.equal(edits.length, 2);
  assert.deepEqual(edits[1].subarray(-3), Buffer.from([2, 0xcf, 0x80]));
  const wal = readFileSync(join(path, "000002.log"));
  const batches = readLog(wal).records.map(decodeBatch);
  assert.deepEqual(
    batches.map((batch) => batch.sequence),
    [1n, 4097n],
  );
  assert.equal(batches[1].mutations[1].cf, 321);
  assert.equal(batches[1].mutations[1].value.length, 100000);
  assert.throws(
    () =>
      writeNativeCheckpoint(path, [{ id: 0, name: "default", entries: [] }]),
    { code: "AlreadyExists" },
  );
  assert.deepEqual(readFileSync(join(path, "000002.log")), wal);
});

test("native export publishes only complete checkpoints to fresh destinations", (t) => {
  const { root, path } = destination(t);
  const family = { id: 0, name: "default", entries: [] };
  assert.throws(() => writeNativeCheckpoint(path, []), invalid);
  assert.throws(() => writeNativeCheckpoint(path, [family, family]), invalid);
  assert.equal(existsSync(path), false);
  function* fail() {
    yield [empty, Buffer.alloc(1024 * 1024)];
    throw new Error("interrupted");
  }
  assert.throws(
    () => writeNativeCheckpoint(path, [{ ...family, entries: fail() }]),
    { code: "IOError" },
  );
  assert.deepEqual(readdirSync(root), []);
  mkdirSync(path);
  assert.throws(() => writeNativeCheckpoint(path, [family]), {
    code: "AlreadyExists",
  });
  assert.deepEqual(readdirSync(path), []);
});
