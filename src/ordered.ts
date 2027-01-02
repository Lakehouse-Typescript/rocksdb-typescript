import { bytes, check, RocksDBError, type Bytes } from "./common.js";

export interface RangeOptions {
  gt?: Bytes;
  gte?: Bytes;
  lt?: Bytes;
  lte?: Bytes;
  prefix?: Bytes;
  reverse?: boolean;
  limit?: number;
}

interface Edge {
  key: Buffer;
  inclusive: boolean;
}

export interface Bounds {
  lower?: Edge;
  upper?: Edge;
}

function tighter(current: Edge | undefined, next: Edge, sign: number): Edge {
  if (!current) return next;
  const cmp = next.key.compare(current.key) * sign;
  return cmp > 0 || (cmp === 0 && !next.inclusive) ? next : current;
}

export function bounds(options: RangeOptions): Bounds {
  check(
    options.gt === undefined || options.gte === undefined,
    "Choose gt or gte",
  );
  check(
    options.lt === undefined || options.lte === undefined,
    "Choose lt or lte",
  );
  const result: Bounds = {};
  if (options.gt !== undefined)
    result.lower = { key: bytes(options.gt), inclusive: false };
  if (options.gte !== undefined)
    result.lower = { key: bytes(options.gte), inclusive: true };
  if (options.lt !== undefined)
    result.upper = { key: bytes(options.lt), inclusive: false };
  if (options.lte !== undefined)
    result.upper = { key: bytes(options.lte), inclusive: true };
  if (options.prefix !== undefined) {
    const key = bytes(options.prefix);
    result.lower = tighter(result.lower, { key, inclusive: true }, 1);
    let i = key.length - 1;
    while (i >= 0 && key[i] === 255) i--;
    if (i >= 0) {
      const end = Buffer.from(key.subarray(0, i + 1));
      end[i]++;
      result.upper = tighter(result.upper, { key: end, inclusive: false }, -1);
    }
  }
  return result;
}

export function before(key: Buffer, lower?: Edge) {
  if (!lower) return false;
  const diff = key.compare(lower.key);
  return diff < 0 || (diff === 0 && !lower.inclusive);
}

export function after(key: Buffer, upper?: Edge) {
  if (!upper) return false;
  const diff = key.compare(upper.key);
  return diff > 0 || (diff === 0 && !upper.inclusive);
}

export interface Row {
  key: Buffer;
  value: Buffer | null;
}

export interface Source {
  get(key: Buffer): Buffer | null | undefined;
  scan(range: Bounds, reverse: boolean): IterableIterator<Row>;
}

export function firstIndex(
  length: number,
  predicate: (index: number) => boolean,
) {
  let lo = 0,
    hi = length;
  while (lo < hi) {
    const mid = lo + Math.floor((hi - lo) / 2);
    if (predicate(mid)) hi = mid;
    else lo = mid + 1;
  }
  return lo;
}

export function scanRows(
  rows: readonly Row[],
  range: Bounds,
  reverse: boolean,
) {
  return scanPages([rows], 0, 1, range, reverse);
}

function* scanPages(
  pages: readonly (readonly Row[])[],
  first: number,
  last: number,
  range: Bounds,
  reverse: boolean,
) {
  const step = reverse ? -1 : 1;
  for (let p = reverse ? last - 1 : first; p >= first && p < last; p += step) {
    const rows = pages[p];
    const start =
      p === first && range.lower
        ? firstIndex(rows.length, (i) => !before(rows[i].key, range.lower))
        : 0;
    const end =
      p === last - 1 && range.upper
        ? firstIndex(rows.length, (i) => after(rows[i].key, range.upper))
        : rows.length;
    if (reverse) {
      for (let i = end - 1; i >= start; i--) yield rows[i];
    } else {
      for (let i = start; i < end; i++) yield rows[i];
    }
  }
}

const pageSize = 256;

function pageAt(pages: Row[][], key: Buffer) {
  return firstIndex(pages.length, (i) => {
    const page = pages[i];
    return page[page.length - 1].key.compare(key) >= 0;
  });
}

function rowAt(page: Row[], key: Buffer) {
  return firstIndex(page.length, (i) => page[i].key.compare(key) >= 0);
}

// Published pages and their rows stay immutable for the lifetime of a view.
// Each update copies the directory once and only the pages it touches.
class OrderedRows implements Source {
  private constructor(private readonly pages: Row[][]) {}

  static build(rows: Map<string, Row>) {
    // The map's Latin-1 IDs have one code unit per byte, in bytewise order.
    const ids = [...rows.keys()].sort();
    const pages: Row[][] = [];
    for (let i = 0; i < ids.length; i += pageSize)
      pages.push(ids.slice(i, i + pageSize).map((id) => rows.get(id)!));
    return new OrderedRows(pages);
  }

  update(rows: Map<string, Row>, edits: Map<string, Buffer>) {
    const pages = this.pages.slice();
    const copied = edits.size > 1 ? new Set<Row[]>() : undefined;
    for (const [id, key] of edits) {
      const row = rows.get(id);
      if (!pages.length) {
        if (row) pages.push([row]);
        continue;
      }
      const i = Math.min(pageAt(pages, key), pages.length - 1);
      let page = pages[i];
      const pos = rowAt(page, key);
      const exists = page[pos]?.key.equals(key);
      if (!exists && !row) continue;
      if (!copied?.has(page)) {
        page = pages[i] = page.slice();
        copied?.add(page);
      }
      if (!row) page.splice(pos, 1);
      else if (exists) page[pos] = row;
      else page.splice(pos, 0, row);

      if (!page.length) pages.splice(i, 1);
      else if (page.length > 2 * pageSize) {
        const right = page.splice(pageSize);
        copied?.add(right);
        pages.splice(i + 1, 0, right);
      } else if (!row && page.length < pageSize / 2 && pages.length > 1) {
        const left = Math.max(0, i - 1);
        const a = pages[left],
          b = pages[left + 1];
        if (a.length + b.length <= 2 * pageSize) {
          const joined = a.concat(b);
          copied?.add(joined);
          pages.splice(left, 2, joined);
        }
      }
    }
    return new OrderedRows(pages);
  }

  get(key: Buffer) {
    const page = this.pages[pageAt(this.pages, key)];
    if (!page) return;
    const row = page[rowAt(page, key)];
    return row?.key.equals(key) ? row.value : undefined;
  }

  scan(range: Bounds, reverse: boolean) {
    const pages = this.pages;
    const start = range.lower ? pageAt(pages, range.lower.key) : 0;
    let end = pages.length;
    if (range.upper && start < end) {
      const page = pages[start];
      end =
        page[page.length - 1].key.compare(range.upper.key) >= 0
          ? start + 1
          : firstIndex(pages.length, (i) =>
              after(pages[i][0].key, range.upper),
            );
    }
    return scanPages(pages, start, end, range, reverse);
  }
}

export class MemTable implements Source {
  readonly rows = new Map<string, Row>();
  private sorted?: OrderedRows;
  private edits?: Map<string, Buffer>;
  size = 0;

  private changed(id: string, key: Buffer) {
    if (!this.sorted) return;
    const edits = (this.edits ??= new Map());
    edits.set(id, key);
    // Coalesce repeated writes. For bulk loads, rebuild on the next ordered
    // read instead of maintaining a second large collection of changed keys.
    if (edits.size > Math.max(16, this.rows.size / 16)) {
      this.sorted = undefined;
      this.edits = undefined;
    }
  }

  put(row: Row) {
    const id = row.key.toString("latin1");
    const prior = this.rows.get(id);
    if (!prior) this.size += row.key.length + 16;
    this.size += (row.value?.length ?? 0) - (prior?.value?.length ?? 0);
    this.rows.set(id, row);
    this.changed(id, row.key);
  }

  remove(key: Buffer) {
    const id = key.toString("latin1");
    const old = this.rows.get(id);
    if (!old) return;
    this.size -= key.length + 16 + (old.value?.length ?? 0);
    this.rows.delete(id);
    this.changed(id, key);
  }

  get(key: Buffer) {
    return this.rows.get(key.toString("latin1"))?.value;
  }

  scan(range: Bounds, reverse: boolean) {
    return this.freeze().scan(range, reverse);
  }

  freeze(): Source {
    if (!this.sorted) this.sorted = OrderedRows.build(this.rows);
    else if (this.edits)
      this.sorted = this.sorted.update(this.rows, this.edits);
    this.edits = undefined;
    return this.sorted;
  }
}

export function lookup(
  sources: readonly Source[],
  key: Buffer,
): Buffer | undefined {
  for (const source of sources) {
    const value = source.get(key);
    if (value !== undefined) return value ?? undefined;
  }
  return undefined;
}

// Sources are newest first. Equal keys advance together, including tombstones.
export function* merge(
  sources: readonly Source[],
  range: Bounds,
  reverse: boolean,
  keepDeletes = false,
) {
  yield* mergeRows(
    sources.map((source) => source.scan(range, reverse)),
    reverse,
    keepDeletes,
  );
}

export function* mergeRows(
  streams: IterableIterator<Row>[],
  reverse: boolean,
  keepDeletes: boolean,
) {
  try {
    const cursors = streams.map((cursor) => ({
      cursor,
      row: cursor.next().value as Row | undefined,
    }));
    const direction = reverse ? -1 : 1;
    while (true) {
      let best: Row | undefined;
      for (const { row } of cursors) {
        if (row && (!best || direction * row.key.compare(best.key) < 0))
          best = row;
      }
      if (!best) return;
      if (best.value !== null || keepDeletes) yield best;
      for (const source of cursors) {
        if (source.row?.key.equals(best.key))
          source.row = source.cursor.next().value;
      }
    }
  } finally {
    for (const stream of streams) stream.return?.();
  }
}

export type Entry = [key: Buffer, value: Buffer];

export class RocksIterator implements Iterable<Entry>, Disposable {
  private current?: Row;
  private stream?: IterableIterator<Row>;
  private backward = false;
  private closed = false;
  private readonly range: Bounds;
  private readonly reverse: boolean;
  private readonly limit: number;
  private remaining: number;

  /** @internal */
  static fromSources(
    sources: Source[],
    options: RangeOptions,
    release: () => void,
  ): RocksIterator {
    return new RocksIterator(sources, options, release);
  }

  private constructor(
    private sources: Source[],
    options: RangeOptions,
    private readonly release: () => void,
  ) {
    this.range = bounds(options);
    this.reverse = options.reverse ?? false;
    this.limit = options.limit ?? Infinity;
    check(
      options.limit === undefined ||
        (Number.isSafeInteger(this.limit) && this.limit >= 0),
      "limit must be a nonnegative integer",
    );
    this.remaining = this.limit;
  }

  private start(backward: boolean, edge?: Edge) {
    this.assertOpen();
    const range = { ...this.range };
    if (edge) {
      if (backward) range.upper = tighter(range.upper, edge, -1);
      else range.lower = tighter(range.lower, edge, 1);
    }
    this.backward = backward;
    this.stream = merge(this.sources, range, backward);
    this.advance();
    return this;
  }

  private advance() {
    // A failed block read must leave the cursor unpositioned until a new seek.
    this.current = undefined;
    if (this.remaining > 0) this.current = this.stream?.next().value;
    if (this.current) this.remaining--;
  }

  private move(backward: boolean) {
    const row = this.position();
    if (this.backward === backward) this.advance();
    else this.start(backward, { key: row.key, inclusive: false });
    return this;
  }

  private assertOpen() {
    if (this.closed) throw new RocksDBError("Closed", "Iterator is closed");
  }

  private position() {
    this.assertOpen();
    if (!this.current)
      throw new RocksDBError(
        "InvalidArgument",
        "Iterator is outside its range",
      );
    return this.current;
  }

  valid() {
    return this.current !== undefined;
  }
  key() {
    return Buffer.from(this.position().key);
  }
  value() {
    return Buffer.from(this.position().value!);
  }
  seekToFirst() {
    this.remaining = this.limit;
    return this.start(false);
  }
  seekToLast() {
    this.remaining = this.limit;
    return this.start(true);
  }
  seek(target: Bytes) {
    this.remaining = this.limit;
    return this.start(false, { key: bytes(target), inclusive: true });
  }
  seekForPrev(target: Bytes) {
    this.remaining = this.limit;
    return this.start(true, { key: bytes(target), inclusive: true });
  }
  next() {
    return this.move(false);
  }
  prev() {
    return this.move(true);
  }

  *[Symbol.iterator](): IterableIterator<Entry> {
    try {
      if (!this.stream) this.reverse ? this.seekToLast() : this.seekToFirst();
      while (this.valid()) {
        yield [this.key(), this.value()];
        if (this.valid()) this.move(this.reverse);
      }
    } finally {
      this.close();
    }
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.stream = undefined;
    this.current = undefined;
    this.sources = [];
    this.release();
  }

  [Symbol.dispose]() {
    this.close();
  }
}
