import { inflateRawSync, zstdDecompressSync } from "node:zlib";
import { xxh32, xxh64Pair, xxh3Pair } from "pure-xxhash";
import { crc32c, maskCrc, readVarint } from "./coding.js";
import { integrity, RocksDBError } from "./common.js";

export const magic = 0x88e241b785f4cff7n;
export const maxBlockSize = 256 * 1024 * 1024;

export function verifyChecksum(
  input: Buffer,
  type: number,
  base: number,
  offset: number,
  stored: number,
) {
  let sum: number;
  switch (type) {
    case 1:
      sum = maskCrc(crc32c(input));
      break;
    case 2:
      sum = xxh32(input);
      break;
    case 3:
      sum = xxh64Pair(input).low;
      break;
    case 4:
      // RocksDB mixes the compression byte separately to avoid a streaming hash.
      sum =
        xxh3Pair(input.subarray(0, -1)).low ^
        Math.imul(input.at(-1)!, 0x6b9083d9);
      break;
    default:
      throw new RocksDBError(
        "NotSupported",
        `Unsupported SST checksum type ${type}`,
      );
  }
  const context = base ? base ^ (offset + Math.floor(offset / 2 ** 32)) : 0;
  integrity(
    (sum + context) >>> 0 === stored,
    `SST checksum mismatch at byte ${offset}`,
  );
}

// Both raw codecs use backwards copies that can overlap their destination.
function expand(input: Buffer, size: number, snappy: boolean) {
  const out = Buffer.allocUnsafe(size);
  let pos = 0,
    written = 0;
  function number(length: number) {
    integrity(pos + length <= input.length, "Short SST compression token");
    const value = input.readUIntLE(pos, length);
    pos += length;
    return value;
  }
  function literal(length: number) {
    integrity(
      pos + length <= input.length && written + length <= size,
      "Invalid SST literal",
    );
    input.copy(out, written, pos, pos + length);
    pos += length;
    written += length;
  }
  function copy(offset: number, length: number) {
    integrity(
      offset > 0 && offset <= written && written + length <= size,
      "Invalid SST back-reference",
    );
    for (let i = 0; i < length; i++, written++)
      out[written] = out[written - offset];
  }
  function lz4Length(length: number) {
    if (length === 15) {
      let next: number;
      do {
        next = number(1);
        length += next;
      } while (next === 255);
    }
    return length;
  }
  while (pos < input.length) {
    const token = number(1);
    if (snappy) {
      const tag = token & 3;
      const count = token >>> 2;
      if (tag === 0) literal(1 + (count < 60 ? count : number(count - 59)));
      else if (tag === 1)
        copy(((token & 224) << 3) + number(1), 4 + (count & 7));
      else copy(number(tag === 2 ? 2 : 4), count + 1);
    } else {
      literal(lz4Length(token >>> 4));
      if (pos === input.length) break;
      copy(number(2), 4 + lz4Length(token & 15));
    }
  }
  integrity(written === size, "Wrong decompressed SST block size");
  return out;
}

export function decompress(
  block: Buffer,
  codec: number,
  version: number,
): Buffer {
  if (codec === 0) return block;
  if (
    ![1, 2, 4, 5, 7].includes(codec) ||
    (version < 2 && codec !== 1 && codec !== 7)
  )
    throw new RocksDBError(
      "NotSupported",
      `Unsupported SST compression ${codec} in format ${version}`,
    );
  const cursor = { offset: 0 };
  const size = readVarint(block, cursor);
  integrity(
    size > 0 && size <= maxBlockSize,
    "Invalid decompressed SST block size",
  );
  const input = block.subarray(cursor.offset);
  if (codec === 1 || codec === 4 || codec === 5)
    return expand(input, size, codec === 1);
  try {
    const decode = codec === 2 ? inflateRawSync : zstdDecompressSync;
    const out = decode(input, { maxOutputLength: size });
    integrity(out.length === size, "Wrong decompressed SST block size");
    return out;
  } catch (cause) {
    throw new RocksDBError("Corruption", "Invalid compressed SST block", {
      cause,
    });
  }
}
