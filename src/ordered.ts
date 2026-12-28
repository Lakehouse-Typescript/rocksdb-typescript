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

export function* scanRows(
  rows: readonly Row[],
  range: Bounds,
  reverse: boolean,
) {
  const start = range.lower
    ? firstIndex(rows.length, (i) => !before(rows[i].key, range.lower))
    : 0;
  const end = range.upper
    ? firstIndex(rows.length, (i) => after(rows[i].key, range.upper))
    : rows.length;
  if (reverse) {
    for (let i = end - 1; i >= start; i--) yield rows[i];
  } else {
    for (let i = start; i < end; i++) yield rows[i];
  }
}

export class MemTable implements Source {
  readonly rows = new Map<string, Row>();
  private sorted?: Row[];
  size = 0;

  put(row: Row) {
    const id = row.key.toString("latin1");
    const prior = this.rows.get(id);
    if (!prior) this.size += row.key.length + 16;
    this.size += (row.value?.length ?? 0) - (prior?.value?.length ?? 0);
    this.rows.set(id, row);
    this.sorted = undefined;
  }

  remove(key: Buffer) {
    const id = key.toString("latin1");
    const old = this.rows.get(id);
    if (!old) return;
    this.size -= key.length + 16 + (old.value?.length ?? 0);
    this.rows.delete(id);
    this.sorted = undefined;
  }

  get(key: Buffer) {
    return this.rows.get(key.toString("latin1"))?.value;
  }

  scan(range: Bounds, reverse: boolean) {
    return scanRows(this.ordered(), range, reverse);
  }

  private ordered() {
    return (this.sorted ??= [...this.rows.values()].sort((a, b) =>
      a.key.compare(b.key),
    ));
  }

  freeze(): Source {
    const rows = this.ordered();
    return {
      get(key) {
        const row =
          rows[firstIndex(rows.length, (i) => rows[i].key.compare(key) >= 0)];
        return row?.key.equals(key) ? row.value : undefined;
      },
      scan: (range, reverse) => scanRows(rows, range, reverse),
    };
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
  constructor(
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
    this.current = this.remaining > 0 ? this.stream?.next().value : undefined;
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
