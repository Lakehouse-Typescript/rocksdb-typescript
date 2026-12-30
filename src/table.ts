import { randomUUID } from "node:crypto";
import {
  closeSync,
  fsyncSync,
  fstatSync,
  openSync,
  readSync,
  unlinkSync,
  writeSync,
} from "node:fs";
import { join } from "node:path";
import { crc32c } from "./coding.js";
import { integrity, RocksDBError } from "./common.js";
import { sameFile } from "./files.js";
import {
  before,
  firstIndex,
  scanRows,
  type Bounds,
  type Row,
  type Source,
} from "./ordered.js";

const MAGIC = Buffer.from("RTSTBL01");
const FOOTER = 16;
const DELETED = 0xffffffff;
const filterLength = (count: number) =>
  Math.max(8, Math.ceil((count * 10) / 8));

function bloom(filter: Buffer, key: Buffer, add: boolean) {
  let h = crc32c(key);
  const step = (h >>> 17) | (h << 15) | 1;
  for (let i = 0; i < 6; i++) {
    const bit = h % (filter.length * 8);
    const mask = 1 << (bit & 7);
    if (add) filter[bit >>> 3] |= mask;
    else if (!(filter[bit >>> 3] & mask)) return false;
    h = (h + step) >>> 0;
  }
  return true;
}

export function writeAll(fd: number, data: Buffer) {
  for (let pos = 0; pos < data.length;) {
    const wrote = writeSync(fd, data, pos, data.length - pos);
    if (!wrote) throw new RocksDBError("IOError", "Short file write");
    pos += wrote;
  }
}

function read(fd: number, at: number, size: number) {
  const block = Buffer.allocUnsafe(size);
  for (let pos = 0; pos < size;) {
    const count = readSync(fd, block, pos, size - pos, at + pos);
    integrity(count > 0, "Truncated sorted table");
    pos += count;
  }
  return block;
}

export interface FileMeta {
  file: string;
  size: number;
  level: number;
  indexCrc: number;
}

interface Block {
  offset: number;
  size: number;
  count: number;
  last: Buffer;
  filter: Buffer;
}

// A shared budget covers every family, including blocks pinned by older views.
export class BlockCache {
  private readonly entries = new Map<Block, Row[]>();
  size = 0;
  hits = 0;
  misses = 0;
  constructor(private readonly capacity: number) {}

  get(block: Block) {
    const rows = this.entries.get(block);
    if (rows) {
      this.hits++;
      this.entries.delete(block);
      this.entries.set(block, rows);
    } else this.misses++;
    return rows;
  }

  add(block: Block, rows: Row[]) {
    if (block.size > this.capacity) return;
    while (this.size + block.size > this.capacity)
      this.remove(this.entries.keys().next().value!);
    this.entries.set(block, rows);
    this.size += block.size;
  }

  remove(block: Block) {
    if (this.entries.delete(block)) this.size -= block.size;
  }
}

function index(fd: number, meta: FileMeta): Block[] {
  integrity(
    fstatSync(fd).size === meta.size && meta.size >= FOOTER,
    "Incorrect table size",
  );
  const footer = read(fd, meta.size - FOOTER, FOOTER);
  const length = footer.readUInt32LE();
  const dataEnd = meta.size - FOOTER - length;
  integrity(
    footer.subarray(8).equals(MAGIC) && dataEnd > 0,
    "Invalid table footer",
  );
  const data = read(fd, dataEnd, length);
  integrity(
    footer.readUInt32LE(4) === meta.indexCrc && crc32c(data) === meta.indexCrc,
    "Table index checksum mismatch",
  );
  const blocks: Block[] = [];
  let offset = 0;
  for (let pos = 0; pos < length;) {
    integrity(pos + 12 <= length, "Incomplete block index");
    const size = data.readUInt32LE(pos);
    const count = data.readUInt32LE(pos + 4);
    const keySize = data.readUInt32LE(pos + 8);
    pos += 12;
    const end = pos + keySize + filterLength(count);
    integrity(
      count > 0 &&
        count * 8 + 4 <= size &&
        offset + size <= dataEnd &&
        end <= length,
      "Invalid block bounds",
    );
    const last = data.subarray(pos, pos + keySize);
    const filter = data.subarray(pos + keySize, end);
    integrity(
      !blocks.length || last.compare(blocks.at(-1)!.last) > 0,
      "Unordered block index",
    );
    blocks.push({ offset, size, count, last, filter });
    pos = end;
    offset += size;
  }
  integrity(offset === dataEnd, "Table index does not cover all blocks");
  return blocks;
}

export class Table implements Source {
  private readonly fd: number;
  private readonly blocks: Block[];
  private refs = 1;

  constructor(
    path: string,
    readonly meta: FileMeta,
    private readonly cache: BlockCache,
  ) {
    this.fd = openSync(join(path, meta.file), "r");
    try {
      this.blocks = index(this.fd, meta);
    } catch (e) {
      closeSync(this.fd);
      throw e;
    }
  }

  retain() {
    this.refs++;
  }

  release() {
    if (--this.refs === 0) {
      for (const block of this.blocks) this.cache.remove(block);
      closeSync(this.fd);
    }
  }

  private load(i: number, verify = false): Row[] {
    const block = this.blocks[i];
    if (!verify) {
      const cached = this.cache.get(block);
      if (cached) return cached;
    }
    const data = read(this.fd, block.offset, block.size);
    const end = block.size - 4;
    integrity(
      crc32c(data.subarray(0, end)) === data.readUInt32LE(end),
      "Table block checksum mismatch",
    );
    const rows: Row[] = [];
    let pos = 0;
    let prior = this.blocks[i - 1]?.last;
    while (pos < end) {
      integrity(pos + 8 <= end, "Incomplete table row");
      const k = data.readUInt32LE(pos);
      const v = data.readUInt32LE(pos + 4);
      pos += 8;
      const next = pos + k + (v === DELETED ? 0 : v);
      integrity(next <= end, "Invalid table row length");
      const key = data.subarray(pos, pos + k);
      integrity(!prior || prior.compare(key) < 0, "Invalid table key order");
      if (verify)
        integrity(bloom(block.filter, key, false), "Inconsistent Bloom filter");
      rows.push({
        key,
        value: v === DELETED ? null : data.subarray(pos + k, next),
      });
      prior = key;
      pos = next;
    }
    integrity(
      rows.length === block.count && block.last.equals(prior!),
      "Table block index mismatch",
    );
    if (!verify) this.cache.add(block, rows);
    return rows;
  }

  verify(path: string) {
    integrity(
      sameFile(this.fd, join(path, this.meta.file)),
      "Table file changed since open",
    );
    index(this.fd, this.meta);
    for (let i = 0; i < this.blocks.length; i++) this.load(i, true);
  }

  private candidate(key: Buffer) {
    const i = firstIndex(
      this.blocks.length,
      (j) => this.blocks[j].last.compare(key) >= 0,
    );
    return i < this.blocks.length && bloom(this.blocks[i].filter, key, false)
      ? i
      : -1;
  }

  private find(rows: Row[], key: Buffer) {
    const row =
      rows[firstIndex(rows.length, (j) => rows[j].key.compare(key) >= 0)];
    return row?.key.equals(key) ? row.value : undefined;
  }

  get(key: Buffer) {
    const block = this.candidate(key);
    if (block !== -1) return this.find(this.load(block), key);
  }

  /** Resolve each candidate block together, even when it exceeds the cache budget. */
  getMany(keys: Buffer[], pending: number[], output: (Buffer | undefined)[]) {
    const groups = new Map<number, number[]>();
    const missing: number[] = [];
    for (const index of pending) {
      const block = this.candidate(keys[index]);
      if (block === -1) missing.push(index);
      else {
        const group = groups.get(block);
        if (group) group.push(index);
        else groups.set(block, [index]);
      }
    }
    for (const [block, indices] of groups) {
      const rows = this.load(block);
      for (const index of indices) {
        const value = this.find(rows, keys[index]);
        if (value === undefined)
          missing.push(index); // Bloom false positive.
        else if (value !== null) output[index] = Buffer.from(value);
      }
    }
    return missing;
  }

  *scan(range: Bounds, reverse: boolean) {
    const n = this.blocks.length;
    const first = range.lower
      ? firstIndex(n, (i) => !before(this.blocks[i].last, range.lower))
      : 0;
    const end = range.upper
      ? Math.min(
          n,
          firstIndex(
            n,
            (i) => this.blocks[i].last.compare(range.upper!.key) >= 0,
          ) + 1,
        )
      : n;
    for (let i = first; i < end; i++) {
      yield* scanRows(
        this.load(reverse ? end - 1 - (i - first) : i),
        range,
        reverse,
      );
    }
  }
}

export function buildTable(
  path: string,
  rows: Iterable<Row>,
  level: number,
  blockSize: number,
): FileMeta | undefined {
  const file = randomUUID() + ".rts";
  const name = join(path, file);
  const fd = openSync(name, "wx");
  let size = 0;
  let pending: Row[] = [];
  let length = 0;
  const parts: Buffer[] = [];
  function flush() {
    if (!pending.length) return;
    const block = Buffer.allocUnsafe(length + 4);
    const filter = Buffer.alloc(filterLength(pending.length));
    let pos = 0;
    for (const { key, value } of pending) {
      pos = block.writeUInt32LE(key.length, pos);
      pos = block.writeUInt32LE(value?.length ?? DELETED, pos);
      pos += key.copy(block, pos);
      if (value) pos += value.copy(block, pos);
      bloom(filter, key, true);
    }
    block.writeUInt32LE(crc32c(block.subarray(0, length)), length);
    writeAll(fd, block);
    size += block.length;
    const header = Buffer.allocUnsafe(12);
    const last = pending.at(-1)!.key;
    header.writeUInt32LE(block.length);
    header.writeUInt32LE(pending.length, 4);
    header.writeUInt32LE(last.length, 8);
    parts.push(header, Buffer.from(last), filter);
    length = 0;
    pending = [];
  }
  let complete = false;
  try {
    for (const row of rows) {
      pending.push(row);
      length += 8 + row.key.length + (row.value?.length ?? 0);
      if (length >= blockSize) flush();
    }
    flush();
    if (!size) return undefined;
    const data = Buffer.concat(parts);
    const indexCrc = crc32c(data);
    const footer = Buffer.allocUnsafe(FOOTER);
    footer.writeUInt32LE(data.length);
    footer.writeUInt32LE(indexCrc, 4);
    MAGIC.copy(footer, 8);
    writeAll(fd, data);
    writeAll(fd, footer);
    fsyncSync(fd);
    complete = true;
    return { file, size: size + data.length + FOOTER, level, indexCrc };
  } finally {
    closeSync(fd);
    if (!complete) unlinkSync(name);
  }
}
