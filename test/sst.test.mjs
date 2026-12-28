import assert from "node:assert/strict";
import {
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { crc32c, maskCrc, readVarint } from "../dist/coding.js";
import { decompress } from "../dist/sst-block.js";
import { readSstFile, writeSstFile } from "../dist/sst.js";

function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), "rocksdb-sst-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return { dir, file: join(dir, "test.sst") };
}

test("SST round trip spans data blocks and prefix restarts with binary keys", (t) => {
  const { file } = fixture(t);
  const rows = Array.from({ length: 2000 }, (_, i) => {
    const key = Buffer.alloc(152, 0x80);
    key.writeUInt32BE(i, 148);
    return [key, Buffer.alloc(i % 97, i)];
  });
  rows.unshift(
    [Buffer.alloc(0), Buffer.alloc(0)],
    [Buffer.of(0), Buffer.alloc(80000, 42)],
  );
  rows.push([Buffer.of(255), Buffer.of(0, 1, 255)]);
  writeSstFile(file, rows);
  const contents = readFileSync(file);
  assert.equal(
    contents.readBigUInt64LE(contents.length - 8),
    0x88e241b785f4cff7n,
  );
  assert.deepEqual([...readSstFile(file)], rows);
  for (const [key, value] of readSstFile(file)) {
    key.fill(0);
    value.fill(0);
  }
  assert.deepEqual([...readSstFile(file)], rows);
});

test("SST writer copies reusable buffers and publishes exclusively", (t) => {
  const { dir, file } = fixture(t);
  function* source() {
    const buf = new Uint8Array(1);
    for (let i = 0; i < 4; i++) {
      buf[0] = i;
      yield [buf, buf];
    }
    yield ["λ", "世界"];
  }
  writeSstFile(file, source());
  assert.throws(() => writeSstFile(file, [["x", "y"]]), {
    code: "AlreadyExists",
  });
  const entries = [...readSstFile(file)];
  assert.equal(entries.length, 5);
  assert.deepEqual(entries[3], [Buffer.of(3), Buffer.of(3)]);
  assert.deepEqual(entries[4], [Buffer.from("λ"), Buffer.from("世界")]);
  assert.deepEqual(readdirSync(dir), ["test.sst"]);
});

test("SST writer rejects unordered and malformed rows without leaving a file", (t) => {
  const { dir, file } = fixture(t);
  for (const rows of [
    [],
    [
      ["b", "1"],
      ["a", "2"],
    ],
    [
      ["", ""],
      ["", ""],
    ],
    [["k"]],
    [["k", null]],
    ["kv"],
  ]) {
    assert.throws(() => writeSstFile(file, rows), { code: "InvalidArgument" });
  }
  function* interrupted() {
    yield ["a", Buffer.alloc(9000)];
    yield ["b", "second"];
    throw new Error("source failed");
  }
  assert.throws(() => writeSstFile(file, interrupted()), /Unable to write/);
  assert.deepEqual(readdirSync(dir), []);
  assert.throws(() => [...readSstFile(file)], { code: "NotFound" });
});

test("SST validates checksums for data, index, properties and metaindex", (t) => {
  const { file } = fixture(t);
  writeSstFile(file, [
    ["a", "1"],
    ["b", "π"],
  ]);
  const data = readFileSync(file);
  const footer = { offset: data.length - 52 };
  const meta = readVarint(data, footer);
  readVarint(data, footer);
  const index = readVarint(data, footer);
  const properties = index + readVarint(data, footer) + 5;
  for (const offset of [0, index, properties, meta, data.length - 1]) {
    const bad = Buffer.from(data);
    bad[offset] ^= 1;
    writeFileSync(file, bad);
    assert.throws(() => [...readSstFile(file)], { code: "Corruption" });
  }
  for (const cutoff of [0, 8, 52, 100, data.length - 1]) {
    writeFileSync(file, data.subarray(0, cutoff));
    assert.throws(() => [...readSstFile(file)], { code: "Corruption" });
  }
});

test("SST rejects invalid restart tables, key prefixes and non-put records even with valid CRC", (t) => {
  const { file } = fixture(t);
  writeSstFile(file, [["a", "x"]]);
  const data = readFileSync(file);
  const footer = { offset: data.length - 52 };
  readVarint(data, footer);
  readVarint(data, footer);
  const index = readVarint(data, footer);
  for (const [offset, code] of [
    [index - 13, "Corruption"],
    [0, "Corruption"],
    [4, "NotSupported"],
  ]) {
    const bad = Buffer.from(data);
    bad[offset] ^= 1;
    bad.writeUInt32LE(maskCrc(crc32c(bad.subarray(0, index - 4))), index - 4);
    writeFileSync(file, bad);
    assert.throws(() => [...readSstFile(file)], { code });
  }
});

test("Snappy and LZ4 permit overlapping copies and reject truncated or out-of-bounds tokens", () => {
  assert.equal(
    decompress(Buffer.of(9, 0, 65, 17, 1), 1, 6).toString(),
    "AAAAAAAAA",
  );
  assert.equal(
    decompress(
      Buffer.of(14, 0x14, 65, 1, 0, 0x50, 66, 67, 68, 69, 70),
      4,
      6,
    ).toString(),
    "AAAAAAAAABCDEF",
  );
  for (const [codec, encoded] of [
    [1, [3, 0, 65]],
    [1, [1, 240]],
    [1, [4, 1, 0]],
    [1, [1, 4, 1, 2]],
    [4, [4, 0, 1, 0]],
    [4, [15, 0xf0]],
    [4, [5, 0x1f, 65, 1, 0, 255]],
    [2, [4, 255]],
    [7, [4, 0]],
  ]) {
    assert.throws(() => decompress(Buffer.from(encoded), codec, 6), {
      code: "Corruption",
    });
  }
  assert.throws(() => decompress(Buffer.of(0), 3, 6), { code: "NotSupported" });
});
