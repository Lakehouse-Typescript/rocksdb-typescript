import { RocksDBError } from "./common.js";

// Each additional table accounts for one more byte after the lookup byte.
// Slicing by eight keeps the checksum of a full block off the per-byte path.
const crcTable = new Uint32Array(8 * 256);
for (let byte = 0; byte < 256; byte++) {
  let crc = byte;
  for (let bit = 0; bit < 8; bit++) {
    crc = (crc >>> 1) ^ (crc & 1 ? 0x82f63b78 : 0);
  }
  crcTable[byte] = crc;
}
for (let i = 256; i < crcTable.length; i++) {
  const previous = crcTable[i - 256];
  crcTable[i] = crcTable[previous & 255] ^ (previous >>> 8);
}

export function crc32c(data: Uint8Array): number {
  let crc = 0xffffffff;
  let i = 0;
  for (; i + 7 < data.length; i += 8) {
    crc ^=
      data[i] | (data[i + 1] << 8) | (data[i + 2] << 16) | (data[i + 3] << 24);
    crc =
      crcTable[7 * 256 + (crc & 255)] ^
      crcTable[6 * 256 + ((crc >>> 8) & 255)] ^
      crcTable[5 * 256 + ((crc >>> 16) & 255)] ^
      crcTable[4 * 256 + (crc >>> 24)] ^
      crcTable[3 * 256 + data[i + 4]] ^
      crcTable[2 * 256 + data[i + 5]] ^
      crcTable[256 + data[i + 6]] ^
      crcTable[data[i + 7]];
  }
  for (; i < data.length; i++) {
    crc = crcTable[(crc ^ data[i]) & 255] ^ (crc >>> 8);
  }
  return ~crc >>> 0;
}

export function maskCrc(crc: number): number {
  return (((crc >>> 15) | (crc << 17)) + 0xa282ead8) >>> 0;
}

// Check all possible fragment ends in one pass, including the tag alone.
export function hasMaskedCrcPrefix(data: Uint8Array, expected: number) {
  let crc = 0xffffffff;
  for (const byte of data) {
    crc = crcTable[(crc ^ byte) & 255] ^ (crc >>> 8);
    if (maskCrc(~crc) === expected) return true;
  }
  return false;
}

export function varint(n: number): Buffer {
  if (!Number.isSafeInteger(n) || n < 0) {
    throw new RocksDBError(
      "InvalidArgument",
      "Expected a nonnegative safe integer",
    );
  }
  const result = Buffer.allocUnsafe(8);
  let offset = 0;
  while (n >= 128) {
    result[offset++] = (n & 127) | 128;
    n = Math.floor(n / 128);
  }
  result[offset++] = n;
  return result.subarray(0, offset);
}

export function readVarint(
  data: Uint8Array,
  cursor: { offset: number },
  end = data.length,
): number {
  let value = 0;
  for (let scale = 1; scale <= Number.MAX_SAFE_INTEGER; scale *= 128) {
    if (cursor.offset >= end || cursor.offset >= data.length) {
      throw new RocksDBError("Corruption", "Truncated varint");
    }
    const byte = data[cursor.offset++]!;
    value += (byte & 127) * scale;
    if (byte < 128 && Number.isSafeInteger(value)) return value;
  }
  throw new RocksDBError(
    "Corruption",
    "Varint exceeds the supported integer range",
  );
}
