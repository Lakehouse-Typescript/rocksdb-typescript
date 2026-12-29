import { RocksDBError } from "./common.js";
import { crc32c, hasMaskedCrcPrefix, maskCrc, readVarint } from "./coding.js";

const BLOCK_SIZE = 32 * 1024;
const HEADER_SIZE = 7;
const BATCH_HEADER_SIZE = 12;
const MAX_SEQUENCE = (1n << 56n) - 1n;
const FULL = 1,
  FIRST = 2,
  MIDDLE = 3,
  LAST = 4;

export type Mutation = { cf: number; key: Buffer; value: Buffer | null };

function varint32Size(value: number): number {
  if (!Number.isInteger(value) || value < 0 || value > 0xffffffff) {
    throw new RocksDBError(
      "InvalidArgument",
      "Write batch field exceeds uint32 range",
    );
  }
  return Math.max(1, Math.ceil((32 - Math.clz32(value)) / 7));
}

function writeVarint32(buffer: Buffer, offset: number, value: number): number {
  while (value >= 128) {
    buffer[offset++] = (value & 127) | 128;
    value >>>= 7;
  }
  buffer[offset++] = value;
  return offset;
}

function writeBytes(buffer: Buffer, offset: number, value: Buffer): number {
  offset = writeVarint32(buffer, offset, value.length);
  buffer.set(value, offset);
  return offset + value.length;
}

export function encodeBatch(
  sequence: bigint,
  mutations: readonly Mutation[],
): Buffer {
  if (
    sequence < 0n ||
    sequence + BigInt(Math.max(0, mutations.length - 1)) > MAX_SEQUENCE
  ) {
    throw new RocksDBError(
      "InvalidArgument",
      "Write batch exceeds the sequence number range",
    );
  }
  let size = BATCH_HEADER_SIZE;
  for (const { cf, key, value } of mutations) {
    size +=
      1 +
      (cf === 0 ? 0 : varint32Size(cf)) +
      varint32Size(key.length) +
      key.length;
    if (value !== null) size += varint32Size(value.length) + value.length;
  }
  const batch = Buffer.allocUnsafe(size);
  batch.writeBigUInt64LE(sequence);
  let offset = batch.writeUInt32LE(mutations.length, 8);
  for (const { cf, key, value } of mutations) {
    batch[offset++] = (cf === 0 ? 0 : 4) | (value === null ? 0 : 1);
    if (cf !== 0) offset = writeVarint32(batch, offset, cf);
    offset = writeBytes(batch, offset, key);
    if (value !== null) offset = writeBytes(batch, offset, value);
  }
  return batch;
}

export function decodeBatch(data: Buffer): {
  sequence: bigint;
  mutations: Mutation[];
} {
  if (data.length < BATCH_HEADER_SIZE) {
    throw new RocksDBError("Corruption", "Truncated write batch header");
  }
  const sequence = data.readBigUInt64LE();
  const count = data.readUInt32LE(8);
  if (sequence + BigInt(Math.max(0, count - 1)) > MAX_SEQUENCE) {
    throw new RocksDBError(
      "Corruption",
      "Write batch sequence number overflow",
    );
  }
  const cursor = { offset: BATCH_HEADER_SIZE };
  function uint32(): number {
    const start = cursor.offset;
    const n = readVarint(data, cursor);
    if (cursor.offset - start > 5 || n > 0xffffffff) {
      throw new RocksDBError("Corruption", "Invalid uint32 in write batch");
    }
    return n;
  }
  function bytes(): Buffer {
    const length = uint32();
    const start = cursor.offset;
    cursor.offset += length;
    if (cursor.offset > data.length) {
      throw new RocksDBError("Corruption", "Truncated write batch field");
    }
    return data.subarray(start, cursor.offset);
  }
  const mutations: Mutation[] = [];
  while (cursor.offset < data.length) {
    const tag = data[cursor.offset++]!;
    if (tag !== 0 && tag !== 1 && tag !== 4 && tag !== 5) {
      throw new RocksDBError(
        "NotSupported",
        `Unsupported write batch tag ${tag}`,
      );
    }
    const cf = tag >= 4 ? uint32() : 0;
    mutations.push({
      cf,
      key: bytes(),
      value: (tag & 1) === 0 ? null : bytes(),
    });
  }
  if (mutations.length !== count) {
    throw new RocksDBError(
      "Corruption",
      "Write batch operation count mismatch",
    );
  }
  return { sequence, mutations };
}

// Both MANIFEST and WAL files frame logical records in independent 32 KiB blocks.
export function frameRecord(data: Buffer, offset: number): Buffer {
  if (!Number.isSafeInteger(offset) || offset < 0) {
    throw new RocksDBError("InvalidArgument", "Invalid log offset");
  }
  const remaining = BLOCK_SIZE - (offset % BLOCK_SIZE);
  const padding = remaining < HEADER_SIZE ? remaining : 0;
  const capacity = BLOCK_SIZE - HEADER_SIZE;
  // Exactly seven bytes left produces an empty FIRST fragment, as in RocksDB.
  const initial = padding ? capacity : remaining - HEADER_SIZE;
  const fragments =
    1 + Math.ceil(Math.max(0, data.length - initial) / capacity);
  const result = Buffer.allocUnsafe(
    padding + fragments * HEADER_SIZE + data.length,
  );
  result.fill(0, 0, padding);
  let pos = padding;
  let consumed = 0;
  for (let i = 0; i < fragments; i++) {
    const size = Math.min(i === 0 ? initial : capacity, data.length - consumed);
    const end = pos + HEADER_SIZE + size;
    result.writeUInt16LE(size, pos + 4);
    result[pos + 6] =
      fragments === 1
        ? FULL
        : i === 0
          ? FIRST
          : i === fragments - 1
            ? LAST
            : MIDDLE;
    result.set(data.subarray(consumed, consumed + size), pos + HEADER_SIZE);
    result.writeUInt32LE(maskCrc(crc32c(result.subarray(pos + 6, end))), pos);
    consumed += size;
    pos = end;
  }
  return result;
}

export function readLog(data: Buffer): {
  records: Buffer[];
  validBytes: number;
} {
  const records: Buffer[] = [];
  let fragments: Buffer[] | undefined;
  let offset = 0;
  let validBytes = 0;
  while (offset < data.length) {
    const remaining = BLOCK_SIZE - (offset % BLOCK_SIZE);
    if (remaining < HEADER_SIZE) {
      const end = Math.min(data.length, offset + remaining);
      while (offset < end) {
        if (data[offset++] !== 0) {
          throw new RocksDBError(
            "Corruption",
            `Invalid block padding at log offset ${offset - 1}`,
          );
        }
      }
      continue;
    }
    if (data.length - offset < HEADER_SIZE) break;
    const expected = data.readUInt32LE(offset);
    const length = data.readUInt16LE(offset + 4);
    const tag = data[offset + 6]!;
    if (length + HEADER_SIZE > remaining) {
      throw new RocksDBError(
        "Corruption",
        `Log fragment crosses block boundary at offset ${offset}`,
      );
    }
    if (tag < FULL || tag > LAST) {
      throw new RocksDBError(
        "Corruption",
        `Invalid log fragment type ${tag} at offset ${offset}`,
      );
    }
    if ((tag === MIDDLE || tag === LAST) !== (fragments !== undefined)) {
      throw new RocksDBError(
        "Corruption",
        `Out-of-order log fragment at offset ${offset}`,
      );
    }
    const end = offset + HEADER_SIZE + length;
    if (end > data.length) {
      // The checksum covers the tag and payload, excluding the length field.
      // A shorter complete fragment can precede more committed records. Only
      // scan the final partial block, and preserve the log if its length is bad.
      if (
        (tag === FULL || tag === LAST) &&
        hasMaskedCrcPrefix(data.subarray(offset + 6), expected)
      ) {
        throw new RocksDBError(
          "Corruption",
          `Incorrect log fragment length at offset ${offset}`,
        );
      }
      break;
    }
    if (maskCrc(crc32c(data.subarray(offset + 6, end))) !== expected) {
      throw new RocksDBError(
        "Corruption",
        `Log checksum mismatch at offset ${offset}`,
      );
    }
    const payload = data.subarray(offset + HEADER_SIZE, end);
    if (tag === FULL) {
      records.push(payload);
    } else if (tag === FIRST) {
      fragments = [payload];
    } else {
      fragments!.push(payload);
      if (tag === LAST) {
        records.push(Buffer.concat(fragments!));
        fragments = undefined;
      }
    }
    offset = end;
    // A torn multi-fragment record must be retried from its first header.
    if (!fragments) validBytes = end;
  }
  return { records, validBytes };
}
