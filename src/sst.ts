import { closeSync, fstatSync, openSync, readSync } from "node:fs";
import { check, integrity, RocksDBError } from "./common.js";
import { readVarint } from "./coding.js";
import {
  decompress,
  magic,
  maxBlockSize,
  verifyChecksum,
} from "./sst-block.js";

export { writeSstFile } from "./sst-write.js";

type Handle = { offset: number; size: number };

function supported(ok: unknown, feature: string): asserts ok {
  if (!ok)
    throw new RocksDBError(
      "NotSupported",
      `Unsupported SST feature: ${feature}`,
    );
}

function handle(data: Buffer, cursor = { offset: 0 }): Handle {
  return { offset: readVarint(data, cursor), size: readVarint(data, cursor) };
}

function read(fd: number, offset: number, length: number): Buffer {
  const data = Buffer.allocUnsafe(length);
  for (let n = 0; n < length;) {
    const count = readSync(fd, data, n, length - n, offset + n);
    integrity(count > 0, "Truncated SST file");
    n += count;
  }
  return data;
}

function openTable(fd: number) {
  const length = fstatSync(fd).size;
  integrity(
    length >= 53 && Number.isSafeInteger(length),
    "Invalid SST file size",
  );
  const footer = read(fd, length - 53, 53);
  const signature = footer.readBigUInt64LE(45);
  const legacy = signature === 0xdb4775248b80fb57n;
  integrity(legacy || signature === magic, "Invalid SST magic number");
  const end = length - (legacy ? 48 : 53);
  const version = legacy ? 0 : footer.readUInt32LE(41);
  supported(
    legacy || (version >= 1 && version <= 6),
    `format version ${version}`,
  );
  const checksum = legacy ? 1 : footer[0]!;
  let base = 0;
  let meta: Handle;
  let index: Handle | undefined;
  if (version === 6) {
    integrity(
      footer.readUInt32LE(1) === 0x007a003e,
      "Bad SST footer signature",
    );
    supported(footer.readBigUInt64LE(33) === 0n, "extended footer flags");
    const stored = footer.readUInt32LE(5);
    footer.writeUInt32LE(0, 5);
    base = footer.readUInt32LE(9);
    integrity(base !== 0, "Missing SST checksum context");
    verifyChecksum(footer, checksum, base, end, stored);
    const size = footer.readUInt32LE(13);
    meta = { offset: end - size - 5, size };
  } else {
    const cursor = { offset: legacy ? 5 : 1 };
    meta = handle(footer, cursor);
    index = handle(footer, cursor);
    integrity(
      meta.offset + meta.size + 5 === end,
      "Invalid SST metaindex location",
    );
  }
  function block({ offset, size }: Handle): Buffer {
    integrity(
      offset >= 0 && size > 0 && offset + size + 5 <= end,
      "Invalid SST block bounds",
    );
    supported(size <= maxBlockSize, "block larger than 256 MiB");
    const data = read(fd, offset, size + 5);
    verifyChecksum(
      data.subarray(0, -4),
      checksum,
      base,
      offset,
      data.readUInt32LE(size + 1),
    );
    return decompress(data.subarray(0, size), data[size]!, version);
  }
  return { meta, index, block, version };
}

// Each restart identifies an independent key. Newer index blocks omit the
// value length and store a signed size delta when keys share a prefix.
function* records(block: Buffer, delta = false) {
  integrity(block.length >= 8, "Short SST block");
  const count = block.readUInt32LE(block.length - 4);
  supported(count < 0x80000000, "hash-indexed data block");
  const end = block.length - (count + 1) * 4;
  integrity(
    count > 0 && end > 0 && block.readUInt32LE(end) === 0,
    "Invalid SST restart array",
  );
  const cursor = { offset: 0 };
  const next = () => readVarint(block, cursor, end);
  let previous: Buffer = Buffer.alloc(0);
  let restart = 0;
  while (cursor.offset < end) {
    const atRestart =
      restart < count &&
      cursor.offset === block.readUInt32LE(end + restart * 4);
    if (atRestart) restart++;
    const shared = next(),
      suffix = next(),
      size = delta ? 0 : next();
    integrity(
      shared <= previous.length && (!atRestart || !shared),
      "Invalid SST key prefix",
    );
    integrity(cursor.offset + suffix + size <= end, "Truncated SST entry");
    const tail = block.subarray(cursor.offset, cursor.offset + suffix);
    const key: Buffer = shared
      ? Buffer.concat([previous.subarray(0, shared), tail])
      : tail;
    previous = key;
    cursor.offset += suffix;
    const begin = cursor.offset;
    if (delta) {
      if (!shared) next();
      next();
    } else cursor.offset += size;
    yield { key, value: block.subarray(begin, cursor.offset), shared };
  }
  integrity(restart === count, "Invalid SST restart offset");
}

function metadata(block: Buffer) {
  const fields = new Map<string, Buffer>();
  let last: Buffer | undefined;
  for (const { key, value } of records(block)) {
    integrity(!last || last.compare(key) < 0, "Unordered SST metadata");
    fields.set(key.toString("latin1"), value);
    last = key;
  }
  return fields;
}

function field(fields: Map<string, Buffer>, name: string) {
  const value = fields.get("rocksdb." + name);
  integrity(value, `Missing SST property ${name}`);
  return value;
}

function* readTable(fd: number): Generator<[Buffer, Buffer]> {
  const table = openTable(fd);
  const meta = metadata(table.block(table.meta));
  supported(!meta.has("rocksdb.range_del"), "range deletions");
  supported(!meta.has("rocksdb.compression_dict"), "compression dictionary");
  const index = table.index ?? handle(field(meta, "index"));
  const props = metadata(table.block(handle(field(meta, "properties"))));
  const property = (name: string) => field(props, name);
  const number = (name: string) => {
    const input = property(name);
    const cursor = { offset: 0 };
    const result = readVarint(input, cursor);
    integrity(cursor.offset === input.length, `Malformed SST property ${name}`);
    return result;
  };
  supported(
    property("comparator").toString() === "leveldb.BytewiseComparator",
    "custom comparator",
  );
  supported(
    props.has("rocksdb.external_sst_file.version"),
    "internal database table",
  );
  const version = property("external_sst_file.version");
  supported(
    version.length === 4 && version.readUInt32LE() === 2,
    "external file version",
  );
  const seq = property("external_sst_file.global_seqno");
  supported(
    seq.length === 8 && seq.readBigUInt64LE() === 0n,
    "assigned global sequence number",
  );
  // RocksDB 7 writes zero here even for later footer versions.
  if (props.has("rocksdb.format.version")) {
    const declared = number("format.version");
    integrity(
      declared === 0 || declared === table.version,
      "SST format version mismatch",
    );
  }
  for (const name of [
    "deleted.keys",
    "merge.operands",
    "num.range-deletions",
  ]) {
    if (props.has("rocksdb." + name)) supported(number(name) === 0, name);
  }
  const indexType = props.get("rocksdb.block.based.table.index.type");
  supported(
    !indexType || (indexType.length === 4 && indexType.readUInt32LE() === 0),
    "non-binary index",
  );
  const flag = (name: string) => {
    if (!props.has("rocksdb." + name)) return false;
    const value = number(name);
    integrity(value <= 1, `Invalid SST flag ${name}`);
    return value === 1;
  };
  const delta = flag("index.value.is.delta.encoded");
  const userKeys = flag("index.key.is.user.key");
  let blocks = 0,
    entries = 0,
    end = 0,
    lastSize = 0,
    rawKeys = 0,
    rawValues = 0;
  let last: Buffer | undefined;
  let separator: Buffer | undefined;
  for (const record of records(table.block(index), delta)) {
    let ref: Handle;
    const cursor = { offset: 0 };
    if (delta && record.shared) {
      const zigzag = readVarint(record.value, cursor);
      const change = zigzag % 2 ? -(zigzag + 1) / 2 : zigzag / 2;
      ref = { offset: end, size: lastSize + change };
    } else ref = handle(record.value, cursor);
    integrity(
      cursor.offset === record.value.length,
      "Malformed SST index handle",
    );
    integrity(
      ref.offset >= end && ref.offset + ref.size + 5 <= index.offset,
      "Overlapping SST blocks",
    );
    lastSize = ref.size;
    end = ref.offset + ref.size + 5;
    blocks++;
    for (const { key, value } of records(table.block(ref))) {
      integrity(key.length >= 8, "Short SST internal key");
      supported(
        key.readBigUInt64LE(key.length - 8) === 1n,
        "versioned key, merge, or deletion",
      );
      const user = key.subarray(0, -8);
      integrity(!last || last.compare(user) < 0, "Unordered SST keys");
      integrity(
        !separator || separator.compare(user) < 0,
        "Incorrect SST index separator",
      );
      separator = undefined;
      last = user;
      entries++;
      rawKeys += key.length;
      rawValues += value.length;
      yield [Buffer.from(user), Buffer.from(value)];
    }
    integrity(userKeys || record.key.length >= 8, "Short SST index key");
    separator = userKeys ? record.key : record.key.subarray(0, -8);
    integrity(
      last && last.compare(separator) <= 0,
      "Incorrect SST index bound",
    );
  }
  integrity(
    entries > 0 && entries === number("num.entries"),
    "Wrong SST entry count",
  );
  integrity(blocks === number("num.data.blocks"), "Wrong SST block count");
  integrity(
    number("raw.key.size") === rawKeys &&
      number("raw.value.size") === rawValues,
    "Wrong SST raw size",
  );
}

/** Read external bytewise puts in key order. Exhaust the iterable to verify every data block. */
export function* readSstFile(path: string): Generator<[Buffer, Buffer]> {
  check(
    typeof path === "string" && path.length > 0 && !path.includes("\0"),
    "Expected an SST file path",
  );
  try {
    const fd = openSync(path, "r");
    try {
      yield* readTable(fd);
    } finally {
      closeSync(fd);
    }
  } catch (cause) {
    if (cause instanceof RocksDBError) throw cause;
    const code = (cause as NodeJS.ErrnoException)?.code;
    throw new RocksDBError(
      code === "ENOENT" ? "NotFound" : "IOError",
      `Unable to read SST: ${path}`,
      { cause },
    );
  }
}
