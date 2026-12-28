import { randomUUID } from "node:crypto";
import {
  closeSync,
  fsyncSync,
  linkSync,
  openSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { syncDir } from "./files.js";
import { bytes, check, RocksDBError, type Bytes } from "./common.js";
import { crc32c, maskCrc, varint } from "./coding.js";
import { magic, maxBlockSize } from "./sst-block.js";

function fixed32(n: number) {
  const buf = Buffer.allocUnsafe(4);
  buf.writeUInt32LE(n);
  return buf;
}

class Block {
  readonly parts: Buffer[] = [];
  readonly restarts: number[] = [];
  size = 0;
  entries = 0;
  last: Buffer = Buffer.alloc(0);

  constructor(private readonly interval = 16) {}

  add(key: Buffer, value: Buffer) {
    let shared = 0;
    if (this.entries % this.interval === 0) this.restarts.push(this.size);
    else {
      while (shared < key.length && key[shared] === this.last[shared]) shared++;
    }
    const suffix = key.subarray(shared);
    const fields = [
      varint(shared),
      varint(suffix.length),
      varint(value.length),
      suffix,
      value,
    ];
    for (const field of fields) this.size += field.length;
    this.parts.push(...fields);
    this.entries++;
    this.last = key;
  }

  finish() {
    check(
      this.size + 4 * (this.restarts.length + 1) <= maxBlockSize,
      "SST block exceeds 256 MiB",
    );
    const offsets = Buffer.allocUnsafe((this.restarts.length + 1) * 4);
    this.restarts.forEach((n, i) => offsets.writeUInt32LE(n, 4 * i));
    offsets.writeUInt32LE(this.restarts.length, offsets.length - 4);
    const data = Buffer.concat([...this.parts, offsets, Buffer.alloc(5)]);
    data.writeUInt32LE(maskCrc(crc32c(data.subarray(0, -4))), data.length - 4);
    return data;
  }
}

function writeTable(fd: number, entries: Iterable<readonly [Bytes, Bytes]>) {
  let offset = 0;
  function writeBlock(block: Block) {
    const data = block.finish();
    const handle = Buffer.concat([varint(offset), varint(data.length - 5)]);
    writeFileSync(fd, data);
    offset += data.length;
    return handle;
  }

  const index = new Block(1);
  let data = new Block();
  let count = 0,
    rawKeys = 0,
    rawValues = 0;
  let previous: Buffer | undefined;
  const put = Buffer.of(1, 0, 0, 0, 0, 0, 0, 0);
  for (const pair of entries) {
    check(
      Array.isArray(pair) && pair.length === 2,
      "Expected an SST key/value pair",
    );
    const key = bytes(pair[0]);
    const value = bytes(pair[1]);
    check(
      !previous || key.compare(previous) > 0,
      "SST keys must be strictly increasing",
    );
    if (data.size >= 4096) {
      index.add(data.last, writeBlock(data));
      data = new Block();
    }
    data.add(Buffer.concat([key, put]), value);
    previous = key;
    count++;
    rawKeys += key.length + 8;
    rawValues += value.length;
  }
  check(count > 0, "An SST file needs at least one entry");
  index.add(data.last, writeBlock(data));
  const dataSize = offset;
  const indexHandle = writeBlock(index);

  const properties: Record<string, Buffer | number> = {
    "block.based.table.index.type": fixed32(0),
    "column.family.id": 0x7fffffff,
    comparator: Buffer.from("leveldb.BytewiseComparator"),
    compression: Buffer.from("NoCompression"),
    "data.size": dataSize,
    "external_sst_file.global_seqno": Buffer.alloc(8),
    "external_sst_file.version": fixed32(2),
    "format.version": 2,
    "index.key.is.user.key": 0,
    "index.size": offset - dataSize,
    "index.value.is.delta.encoded": 0,
    "num.data.blocks": index.entries,
    "num.entries": count,
    "raw.key.size": rawKeys,
    "raw.value.size": rawValues,
  };
  const props = new Block();
  for (const name of Object.keys(properties).sort()) {
    const value = properties[name];
    props.add(
      Buffer.from("rocksdb." + name),
      typeof value === "number" ? varint(value) : value,
    );
  }
  const meta = new Block(1);
  meta.add(Buffer.from("rocksdb.properties"), writeBlock(props));
  const footer = Buffer.alloc(53);
  footer[0] = 1;
  Buffer.concat([writeBlock(meta), indexHandle]).copy(footer, 1);
  footer.writeUInt32LE(2, 41);
  footer.writeBigUInt64LE(magic, 45);
  writeFileSync(fd, footer);
}

/** Publish an external RocksDB SST containing strictly ordered bytewise puts. */
export function writeSstFile(
  path: string,
  entries: Iterable<readonly [Bytes, Bytes]>,
): void {
  check(
    typeof path === "string" && path.length > 0 && !path.includes("\0"),
    "Expected an SST file path",
  );
  check(
    typeof entries?.[Symbol.iterator] === "function",
    "Expected an iterable of SST entries",
  );
  const target = resolve(path);
  const temp = join(dirname(target), `.${randomUUID()}.sst.tmp`);
  try {
    const fd = openSync(temp, "wx");
    try {
      try {
        writeTable(fd, entries);
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      // Linking publishes the complete file only if the destination is still free.
      linkSync(temp, target);
    } finally {
      unlinkSync(temp);
    }
    syncDir(dirname(target));
  } catch (cause) {
    if (cause instanceof RocksDBError) throw cause;
    if ((cause as NodeJS.ErrnoException)?.code === "EEXIST")
      throw new RocksDBError("AlreadyExists", `SST already exists: ${path}`, {
        cause,
      });
    throw new RocksDBError("IOError", `Unable to write SST: ${path}`, {
      cause,
    });
  }
}
