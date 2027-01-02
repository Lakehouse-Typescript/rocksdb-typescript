import { operations, WriteBatch, type FamilyRef } from "./batch.js";
import { bytes, check, RocksDBError, type Bytes } from "./common.js";
import { writeNativeCheckpoint } from "./native.js";
import {
  lookup,
  MemTable,
  merge,
  RocksIterator,
  type RangeOptions,
  type Source,
} from "./ordered.js";
import { readSstFile, writeSstFile } from "./sst.js";
import { Family, Storage, type StorageOptions } from "./storage.js";
import { Table } from "./table.js";
import type { Mutation } from "./wal.js";

export type MergeOperator = (
  existing: Buffer | undefined,
  operand: Buffer,
  key: Buffer,
) => Bytes;

export interface OpenOptions extends StorageOptions {
  mergeOperator?: MergeOperator;
}

export interface ReadOptions {
  columnFamily?: FamilyRef;
  snapshot?: Snapshot;
}

export interface WriteOptions {
  columnFamily?: FamilyRef;
  sync?: boolean;
}

export interface IteratorOptions extends RangeOptions, ReadOptions {}

type View = { family: Family; sources: Source[] };
type Views = Map<string, View>;

function copy(value: Buffer | undefined) {
  return value === undefined ? undefined : Buffer.from(value);
}

function tables(sources: Source[]) {
  return sources.filter((s) => s instanceof Table);
}

function* entries(sources: Source[]) {
  for (const row of merge(sources, {}, false))
    yield [row.key, row.value!] as const;
}

const handle = Symbol("family");
const resolveView = Symbol("view");

class Core {
  private readonly resources = new Set<{ close(): void }>();
  private readonly versions = new Map<number, Map<string, bigint>>();
  private readonly transactions = new Set<Snapshot>();
  private writing = false;
  closed = false;

  constructor(
    readonly storage: Storage,
    readonly mergeOperator?: MergeOperator,
  ) {}

  open() {
    if (this.closed) throw new RocksDBError("Closed", "Database is closed");
  }

  writable() {
    this.open();
    if (this.writing)
      throw new RocksDBError("Busy", "A write is already in progress");
    this.storage.writable();
  }

  resolve(ref: FamilyRef = "default", snapshot?: Snapshot): View {
    this.open();
    const name = typeof ref === "string" ? ref : ref.name;
    const family = this.storage.families.get(name);
    const view = snapshot
      ? snapshot[resolveView](this, name)
      : family && { family, sources: family.sources() };
    if (!view || (typeof ref !== "string" && ref[handle] !== view.family)) {
      throw new RocksDBError(
        "NotFound",
        "Unknown or stale column family: " + name,
      );
    }
    return view;
  }

  get(key: Bytes, options: ReadOptions) {
    return copy(
      lookup(
        this.resolve(options.columnFamily, options.snapshot).sources,
        bytes(key),
      ),
    );
  }

  multiGet(keys: readonly Bytes[], options: ReadOptions) {
    const { sources } = this.resolve(options.columnFamily, options.snapshot);
    if (keys.length < 2 || !sources.some((source) => source instanceof Table))
      return keys.map((key) => copy(lookup(sources, bytes(key))));
    // Borrow Buffer views for this synchronous lookup. Results own their bytes.
    const inputs = keys.map((key) => (Buffer.isBuffer(key) ? key : bytes(key)));
    const output: (Buffer | undefined)[] = keys.map(() => undefined);
    let pending: number[] = [];
    inputs.forEach((_, i) => pending.push(i));
    // Only misses reach older sources. A tombstone resolves a key as absent.
    for (const source of sources) {
      if (!pending.length) break;
      if (source instanceof Table)
        pending = source.getMany(inputs, pending, output);
      else
        pending = pending.filter((i) => {
          const value = source.get(inputs[i]);
          if (value === undefined) return true;
          if (value !== null) output[i] = Buffer.from(value);
          return false;
        });
    }
    return output;
  }

  iterator(sources: Source[], options: RangeOptions) {
    const files = tables(sources);
    const it = RocksIterator.fromSources(
      sources.map((s) => (s instanceof MemTable ? s.freeze() : s)),
      options,
      () => {
        for (const file of files) file.release();
        this.resources.delete(it);
      },
    );
    for (const file of files) file.retain();
    this.resources.add(it);
    return it;
  }

  snapshot() {
    this.open();
    const views: Views = new Map();
    for (const family of this.storage.families.values()) {
      views.set(family.name, { family, sources: family.sources(true) });
      for (const file of family.tables) file.retain();
    }
    const result = Snapshot.fromViews(this, views, () =>
      this.resources.delete(result),
    );
    this.resources.add(result);
    return result;
  }

  begin() {
    this.writable();
    const snapshot = this.snapshot();
    this.transactions.add(snapshot);
    const result = Transaction.fromSnapshot(this, snapshot, () => {
      this.transactions.delete(snapshot);
      const oldest = this.transactions.values().next().value;
      if (!oldest) this.versions.clear();
      else if (oldest.sequence > snapshot.sequence) {
        // Keys are ordered by last write. Only changes after the oldest
        // transaction began can still conflict with an active transaction.
        for (const [cf, keys] of this.versions) {
          for (const [key, version] of keys) {
            if (version > oldest.sequence) break;
            keys.delete(key);
          }
          if (!keys.size) this.versions.delete(cf);
        }
      }
      this.resources.delete(result);
    });
    this.resources.add(result);
    return result;
  }

  conflict(family: Family, keys: Iterable<string>, sequence: bigint) {
    if (this.storage.families.get(family.name) !== family)
      throw new RocksDBError("Conflict", "Column family changed");
    const versions = this.versions.get(family.id);
    if (versions)
      for (const key of keys) {
        if ((versions.get(key) ?? 0n) > sequence)
          throw new RocksDBError(
            "Conflict",
            "Key changed after transaction start",
          );
      }
  }

  private recordVersion(cf: number, key: string) {
    let versions = this.versions.get(cf);
    if (!versions) this.versions.set(cf, (versions = new Map()));
    versions.delete(key);
    versions.set(key, this.storage.sequence);
  }

  commit(rows: Mutation[], sync?: boolean) {
    this.storage.write(rows, sync);
    if (this.transactions.size)
      for (const row of rows)
        this.recordVersion(row.cf, row.key.toString("latin1"));
  }

  ingest(path: string, options: WriteOptions) {
    const { sync, columnFamily } = options;
    this.writable();
    const { family } = this.resolve(columnFamily);
    if (!this.storage.path) {
      const rows: Mutation[] = [];
      for (const [key, value] of readSstFile(path))
        rows.push({ cf: family.id, key, value });
      this.commit(rows, sync);
      return;
    }
    const changes = this.transactions.size ? new Set<string>() : undefined;
    function* rows() {
      for (const [key, value] of readSstFile(path)) {
        changes?.add(key.toString("latin1"));
        yield { key, value };
      }
    }
    this.storage.ingest(family, rows());
    if (changes) for (const key of changes) this.recordVersion(family.id, key);
  }

  write(batch: WriteBatch, sync?: boolean) {
    this.writable();
    check(batch instanceof WriteBatch, "Expected a WriteBatch");
    this.writing = true;
    try {
      const rows: Mutation[] = [];
      const staged = new Map<Family, MemTable>();
      const ops = batch[operations].slice();
      const overlay = ops.some(
        (op) => op.kind === "range" || op.kind === "merge",
      );
      for (const op of ops) {
        const { family, sources } = this.resolve(op.family);
        let mem = staged.get(family);
        if (overlay && !mem) staged.set(family, (mem = new MemTable()));
        const append = (key: Buffer, value: Buffer | null) => {
          const row = { cf: family.id, key, value };
          mem?.put(row);
          rows.push(row);
        };
        switch (op.kind) {
          case "put":
            append(op.key, op.value);
            break;
          case "delete":
            append(op.key, null);
            break;
          case "merge": {
            check(
              this.mergeOperator,
              "Configure a mergeOperator before calling merge",
            );
            const old = copy(lookup([mem!, ...sources], op.key));
            const value = this.mergeOperator(
              old,
              Buffer.from(op.value),
              Buffer.from(op.key),
            );
            append(op.key, bytes(value));
            break;
          }
          case "range": {
            const range = {
              lower: { key: op.key, inclusive: true },
              upper: { key: op.end, inclusive: false },
            };
            for (const { key } of merge(
              [mem!.freeze(), ...sources],
              range,
              false,
            ))
              append(Buffer.from(key), null);
          }
        }
      }
      this.commit(rows, sync);
    } finally {
      this.writing = false;
    }
  }

  close() {
    if (this.closed) return;
    if (this.writing)
      throw new RocksDBError("Busy", "A write is already in progress");
    this.closed = true;
    for (const resource of this.resources) resource.close();
    this.storage.close();
  }
}

export class Snapshot implements Disposable {
  readonly sequence: bigint;
  private closed = false;
  /** @internal */
  static fromViews(core: Core, views: Views, release: () => void): Snapshot {
    return new Snapshot(core, views, release);
  }

  private constructor(
    private readonly core: Core,
    private readonly views: Views,
    private readonly release: () => void,
  ) {
    this.sequence = core.storage.sequence;
  }

  /** @internal */
  [resolveView](core: Core, name: string) {
    check(core === this.core, "Snapshot belongs to another database");
    if (this.closed) throw new RocksDBError("Closed", "Snapshot is closed");
    return this.views.get(name);
  }

  get(key: Bytes, columnFamily?: FamilyRef) {
    return this.core.get(key, { columnFamily, snapshot: this });
  }
  multiGet(keys: readonly Bytes[], columnFamily?: FamilyRef) {
    return this.core.multiGet(keys, { columnFamily, snapshot: this });
  }

  iterator(options: Omit<IteratorOptions, "snapshot"> = {}) {
    const { columnFamily, ...range } = options;
    return this.core.iterator(
      this.core.resolve(columnFamily, this).sources,
      range,
    );
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    for (const view of this.views.values())
      for (const file of tables(view.sources)) file.release();
    this.views.clear();
    this.release();
  }
  [Symbol.dispose]() {
    this.close();
  }
}

export class Transaction implements Disposable {
  private readonly changes = new Map<Family, MemTable>();
  private readonly watched = new Map<Family, Set<string>>();
  private closed = false;
  /** @internal */
  static fromSnapshot(
    core: Core,
    base: Snapshot,
    release: () => void,
  ): Transaction {
    return new Transaction(core, base, release);
  }

  private constructor(
    private readonly core: Core,
    private readonly base: Snapshot,
    private readonly release: () => void,
  ) {}

  private view(ref?: FamilyRef) {
    if (this.closed) throw new RocksDBError("Closed", "Transaction is closed");
    const { family, sources } = this.core.resolve(ref, this.base);
    const delta = this.changes.get(family);
    return { family, sources: delta ? [delta, ...sources] : sources };
  }

  get(key: Bytes, family?: FamilyRef) {
    return copy(lookup(this.view(family).sources, bytes(key)));
  }

  getForUpdate(key: Bytes, ref?: FamilyRef) {
    const { family, sources } = this.view(ref);
    const k = bytes(key);
    let keys = this.watched.get(family);
    if (!keys) this.watched.set(family, (keys = new Set()));
    keys.add(k.toString("latin1"));
    return copy(lookup(sources, k));
  }

  private set(key: Bytes, value: Buffer | null, ref?: FamilyRef) {
    const { family } = this.view(ref);
    let delta = this.changes.get(family);
    if (!delta) this.changes.set(family, (delta = new MemTable()));
    delta.put({ key: bytes(key), value });
    return this;
  }

  put(key: Bytes, value: Bytes, family?: FamilyRef) {
    return this.set(key, bytes(value), family);
  }
  delete(key: Bytes, family?: FamilyRef) {
    return this.set(key, null, family);
  }

  iterator(options: Omit<IteratorOptions, "snapshot"> = {}) {
    const { columnFamily, ...range } = options;
    return this.core.iterator(this.view(columnFamily).sources, range);
  }

  commit(options: Pick<WriteOptions, "sync"> = {}) {
    const { sync } = options;
    this.core.writable();
    if (this.closed) throw new RocksDBError("Closed", "Transaction is closed");
    try {
      const rows: Mutation[] = [];
      for (const [family, keys] of this.watched)
        this.core.conflict(family, keys, this.base.sequence);
      for (const [family, delta] of this.changes) {
        this.core.conflict(family, delta.rows.keys(), this.base.sequence);
        for (const row of delta.rows.values())
          rows.push({ cf: family.id, ...row });
      }
      this.core.commit(rows, sync);
    } finally {
      this.close();
    }
  }

  rollback() {
    this.close();
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    this.changes.clear();
    this.watched.clear();
    this.base.close();
    this.release();
  }
  [Symbol.dispose]() {
    this.close();
  }
}

export class ColumnFamily {
  /** @internal */
  readonly [handle]: Family;
  /** @internal */
  static fromFamily(db: RocksDB, family: Family): ColumnFamily {
    return new ColumnFamily(db, family);
  }

  private constructor(
    private readonly db: RocksDB,
    family: Family,
  ) {
    this[handle] = family;
  }
  get name() {
    return this[handle].name;
  }
  get id() {
    return this[handle].id;
  }

  get(key: Bytes, options: Pick<ReadOptions, "snapshot"> = {}) {
    return this.db.get(key, { ...options, columnFamily: this });
  }
  getText(key: Bytes, options: Pick<ReadOptions, "snapshot"> = {}) {
    return this.get(key, options)?.toString();
  }
  has(key: Bytes, options: Pick<ReadOptions, "snapshot"> = {}) {
    return this.get(key, options) !== undefined;
  }
  multiGet(
    keys: readonly Bytes[],
    options: Pick<ReadOptions, "snapshot"> = {},
  ) {
    return this.db.multiGet(keys, { ...options, columnFamily: this });
  }
  put(key: Bytes, value: Bytes, options: Pick<WriteOptions, "sync"> = {}) {
    this.db.put(key, value, { ...options, columnFamily: this });
  }
  delete(key: Bytes, options: Pick<WriteOptions, "sync"> = {}) {
    this.db.delete(key, { ...options, columnFamily: this });
  }
  merge(key: Bytes, value: Bytes, options: Pick<WriteOptions, "sync"> = {}) {
    this.db.merge(key, value, { ...options, columnFamily: this });
  }
  deleteRange(
    start: Bytes,
    end: Bytes,
    options: Pick<WriteOptions, "sync"> = {},
  ) {
    this.db.deleteRange(start, end, { ...options, columnFamily: this });
  }
  iterator(options: Omit<IteratorOptions, "columnFamily"> = {}) {
    return this.db.iterator({ ...options, columnFamily: this });
  }
  exportSst(path: string, options: Pick<ReadOptions, "snapshot"> = {}) {
    this.db.exportSst(path, { ...options, columnFamily: this });
  }
  ingestExternalFile(path: string, options: Pick<WriteOptions, "sync"> = {}) {
    this.db.ingestExternalFile(path, { ...options, columnFamily: this });
  }
}

export class RocksDB implements Disposable {
  private constructor(private readonly core: Core) {}

  static open(path?: string, options: OpenOptions = {}): RocksDB {
    const { mergeOperator, ...storageOptions } = options;
    check(
      mergeOperator === undefined || typeof mergeOperator === "function",
      "Invalid mergeOperator",
    );
    const storage = new Storage(path, storageOptions);
    return new RocksDB(new Core(storage, mergeOperator));
  }

  get closed() {
    return this.core.closed;
  }
  get latestSequenceNumber() {
    this.core.open();
    return this.core.storage.sequence;
  }

  put(key: Bytes, value: Bytes, options: WriteOptions = {}) {
    this.write(new WriteBatch().put(key, value, options.columnFamily), options);
  }
  delete(key: Bytes, options: WriteOptions = {}) {
    this.write(new WriteBatch().delete(key, options.columnFamily), options);
  }
  deleteRange(start: Bytes, end: Bytes, options: WriteOptions = {}) {
    this.write(
      new WriteBatch().deleteRange(start, end, options.columnFamily),
      options,
    );
  }
  merge(key: Bytes, value: Bytes, options: WriteOptions = {}) {
    this.write(
      new WriteBatch().merge(key, value, options.columnFamily),
      options,
    );
  }
  write(batch: WriteBatch, options: Pick<WriteOptions, "sync"> = {}) {
    this.core.write(batch, options.sync);
  }

  get(key: Bytes, options: ReadOptions = {}) {
    return this.core.get(key, options);
  }
  getText(key: Bytes, options: ReadOptions = {}) {
    return this.get(key, options)?.toString();
  }
  has(key: Bytes, options: ReadOptions = {}) {
    return this.get(key, options) !== undefined;
  }
  multiGet(keys: readonly Bytes[], options: ReadOptions = {}) {
    return this.core.multiGet(keys, options);
  }
  iterator(options: IteratorOptions = {}) {
    const { columnFamily, snapshot, ...range } = options;
    return this.core.iterator(
      this.core.resolve(columnFamily, snapshot).sources,
      range,
    );
  }
  snapshot() {
    return this.core.snapshot();
  }
  beginTransaction() {
    return this.core.begin();
  }

  listColumnFamilies() {
    this.core.open();
    return [...this.core.storage.families.keys()];
  }
  columnFamily(name: string) {
    return ColumnFamily.fromFamily(this, this.core.resolve(name).family);
  }
  createColumnFamily(name: string) {
    this.core.writable();
    return ColumnFamily.fromFamily(this, this.core.storage.create(name));
  }
  dropColumnFamily(ref: FamilyRef) {
    this.core.writable();
    this.core.storage.drop(this.core.resolve(ref).family);
  }

  flush() {
    this.core.writable();
    this.core.storage.flush();
  }
  syncWAL() {
    this.core.writable();
    this.core.storage.syncWal();
  }
  compactRange() {
    this.core.writable();
    this.core.storage.flush(true);
  }
  checkpoint(path: string) {
    this.core.open();
    this.core.storage.checkpoint(path);
  }
  verifyChecksum() {
    this.core.open();
    this.core.storage.verify();
  }

  exportNative(path: string) {
    this.core.open();
    writeNativeCheckpoint(
      path,
      [...this.core.storage.families.values()].map((f) => ({
        id: f.id,
        name: f.name,
        entries: entries(f.sources()),
      })),
    );
  }
  exportSst(path: string, options: ReadOptions = {}) {
    const { sources } = this.core.resolve(
      options.columnFamily,
      options.snapshot,
    );
    writeSstFile(path, entries(sources));
  }
  ingestExternalFile(path: string, options: WriteOptions = {}) {
    this.core.ingest(path, options);
  }

  stats() {
    this.core.open();
    const {
      sequence,
      memBytes,
      walBytes,
      cache,
      flushes,
      compactions,
      families,
    } = this.core.storage;
    const files = [...families.values()].flatMap((f) => f.tables);
    return {
      sequence,
      columnFamilies: families.size,
      memTableBytes: memBytes,
      walBytes,
      flushes,
      compactions,
      tableFiles: files.length,
      tableBytes: files.reduce((n, t) => n + t.meta.size, 0),
      blockCacheBytes: cache.size,
      blockCacheHits: cache.hits,
      blockCacheMisses: cache.misses,
    };
  }

  close() {
    this.core.close();
  }
  [Symbol.dispose]() {
    this.close();
  }
}
