import { constants } from "node:buffer";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  closeSync,
  existsSync,
  fsyncSync,
  ftruncateSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { publishCheckpoint, sameFile, syncDir } from "./files.js";
import { dirname, join, resolve } from "node:path";
import { check, integrity, RocksDBError } from "./common.js";
import {
  MemTable,
  merge,
  mergeRows,
  type Row,
  type Source,
} from "./ordered.js";
import { BlockCache, buildTable, Table, writeAll } from "./table.js";
import {
  decodeBatch,
  encodeBatch,
  frameRecord,
  readLog,
  type Mutation,
} from "./wal.js";
import {
  type FamilyMeta,
  CATALOG,
  owned,
  uint32,
  validName,
  readCatalog,
  publish,
  removeObsolete,
} from "./catalog-file.js";

export interface StorageOptions {
  createIfMissing?: boolean;
  errorIfExists?: boolean;
  readOnly?: boolean;
  sync?: boolean;
  writeBufferSize?: number;
  blockSize?: number;
  blockCacheSize?: number;
  compactionTrigger?: number;
}

export function checkName(name: string) {
  check(
    validName(name),
    "A column family needs a nonempty UTF-8 name without NUL bytes",
  );
}

function init(
  path: string,
  families: FamilyMeta[],
  nextId: number,
  sequence: bigint,
) {
  const wal = randomUUID() + ".wal";
  writeFileSync(join(path, wal), "", { flag: "wx", flush: true });
  publish(path, {
    version: 1,
    sequence: String(sequence),
    nextId,
    wal,
    families,
  });
  syncDir(path);
}

function lock(path: string, shared: boolean) {
  const fd = openSync(path, "r");
  // flock(2) belongs to the open file description inherited as descriptor 3.
  // The kernel releases it on close, including a crash or SIGKILL.
  const result = spawnSync("flock", ["-n", shared ? "-s" : "-x", "3"], {
    stdio: ["ignore", "ignore", "pipe", fd],
  });
  if (result.status === 0) return fd;
  closeSync(fd);
  if (result.status === 1) throw new RocksDBError("Busy", "Database is locked");
  throw new RocksDBError(
    "IOError",
    "Directory locking requires the flock utility and a local filesystem with advisory locks",
    { cause: result.error },
  );
}

export class Family {
  mem = new MemTable();
  tables: Table[] = [];
  constructor(
    readonly id: number,
    readonly name: string,
  ) {}
  detach() {
    this.mem = new MemTable();
    this.tables = [];
  }
  sources(freeze = false): Source[] {
    return [freeze ? this.mem.freeze() : this.mem, ...this.tables];
  }
}

function numeric(value: number, min: number, option: string) {
  check(
    Number.isSafeInteger(value) && value >= min,
    option + " must be an integer >= " + min,
  );
  return value;
}

export class Storage {
  readonly families = new Map<string, Family>();
  private byId = new Map<number, Family>();
  readonly cache: BlockCache;
  readonly readOnly: boolean;
  private readonly bufferSize: number;
  private readonly blockSize: number;
  private readonly trigger: number;
  private readonly sync: boolean;
  private lockFd?: number;
  private walFd?: number;
  private wal = "";
  private checkpointSequence = 0n;
  private nextId = 1;
  private failed = false;
  sequence = 0n;
  walBytes = 0;
  memBytes = 0;
  flushes = 0;
  compactions = 0;

  constructor(
    readonly path: string | undefined,
    options: StorageOptions,
  ) {
    this.readOnly = options.readOnly ?? false;
    this.sync = options.sync ?? false;
    this.cache = new BlockCache(
      numeric(options.blockCacheSize ?? 8 * 1024 * 1024, 0, "blockCacheSize"),
    );
    this.bufferSize = numeric(
      options.writeBufferSize ?? 4 * 1024 * 1024,
      1,
      "writeBufferSize",
    );
    this.blockSize = numeric(options.blockSize ?? 16384, 1, "blockSize");
    this.trigger = numeric(
      options.compactionTrigger ?? 4,
      2,
      "compactionTrigger",
    );
    if (path === undefined) {
      check(!this.readOnly, "A read-only database requires a directory");
      this.install([new Family(0, "default")]);
      return;
    }
    check(
      typeof path === "string" && path.length > 0,
      "Expected a database directory",
    );
    this.path = path = resolve(path);
    const create = !this.readOnly && (options.createIfMissing ?? true);
    if (!existsSync(path)) {
      if (!create)
        throw new RocksDBError("NotFound", "Database directory does not exist");
      mkdirSync(path, { recursive: true });
      syncDir(dirname(path));
    }
    this.lockFd = lock(path, this.readOnly);
    try {
      if (existsSync(join(path, CATALOG))) {
        if (options.errorIfExists)
          throw new RocksDBError("AlreadyExists", "Database already exists");
      } else {
        if (!create)
          throw new RocksDBError(
            "NotFound",
            "Database manifest does not exist",
          );
        const contents = readdirSync(path);
        if (contents.some((name) => owned.test(name)))
          throw new RocksDBError(
            "Corruption",
            "Missing manifest in an existing database",
          );
        if (contents.length)
          throw new RocksDBError(
            "InvalidArgument",
            "Choose an empty directory for a new database",
          );
        init(path, [{ id: 0, name: "default", tables: [] }], 1, 0n);
      }
      const catalog = readCatalog(path);
      this.nextId = catalog.nextId;
      this.sequence = this.checkpointSequence = BigInt(catalog.sequence);
      this.wal = catalog.wal;
      const live = new Set([this.wal]);
      for (const { name, id, tables } of catalog.families) {
        const family = new Family(id, name);
        this.families.set(name, family);
        this.byId.set(id, family);
        for (const meta of tables) {
          family.tables.push(new Table(path, meta, this.cache));
          live.add(meta.file);
        }
      }
      const file = join(path, this.wal);
      const data = readFileSync(file);
      this.walBytes = this.replay(data, true);
      if (!this.readOnly) {
        this.walFd = openSync(file, "a");
        if (data.length !== this.walBytes)
          ftruncateSync(this.walFd, this.walBytes);
        for (const name of readdirSync(path)) {
          if (owned.test(name) && !live.has(name))
            removeObsolete(join(path, name));
        }
      }
    } catch (e) {
      this.close();
      if ((e as NodeJS.ErrnoException).code === "ENOENT")
        throw new RocksDBError(
          "Corruption",
          "Missing file referenced by manifest",
          { cause: e },
        );
      throw e;
    }
  }

  private install(families: Family[]) {
    this.families.clear();
    this.byId.clear();
    for (const family of families) {
      this.families.set(family.name, family);
      this.byId.set(family.id, family);
    }
  }

  private replay(data: Buffer, apply: boolean) {
    const { records, validBytes } = readLog(data);
    let sequence = this.checkpointSequence;
    for (const record of records) {
      const batch = decodeBatch(record);
      integrity(
        batch.sequence === sequence + 1n && batch.mutations.length > 0,
        "Discontinuous WAL sequence",
      );
      for (const row of batch.mutations) {
        integrity(
          this.byId.has(row.cf),
          "WAL references an unknown column family",
        );
        if (apply)
          this.apply({
            cf: row.cf,
            key: Buffer.from(row.key),
            value: row.value && Buffer.from(row.value),
          });
      }
      sequence += BigInt(batch.mutations.length);
    }
    if (apply) this.sequence = sequence;
    else
      // A reader can retain a torn tail from open. A writer has trimmed it
      // and must append exactly at the last complete record.
      integrity(
        sequence === this.sequence &&
          validBytes === this.walBytes &&
          (this.readOnly || data.length === validBytes),
        "WAL changed since open",
      );
    return validBytes;
  }

  private apply(row: Mutation) {
    const mem = this.byId.get(row.cf)!.mem;
    const prior = mem.size;
    if (row.value === null && !this.path) mem.remove(row.key);
    else mem.put(row);
    this.memBytes += mem.size - prior;
  }

  writable() {
    if (this.readOnly)
      throw new RocksDBError("ReadOnly", "Database was opened read-only");
    if (this.failed)
      throw new RocksDBError("IOError", "Reopen after a storage error");
  }

  write(rows: readonly Mutation[], sync = this.sync) {
    this.writable();
    if (!rows.length) return;
    let bytes = 12;
    for (const row of rows) {
      check(this.byId.has(row.cf), "Write references a dropped column family");
      check(
        row.key.length <= constants.MAX_STRING_LENGTH,
        "Key exceeds the platform string size limit",
      );
      bytes += 16 + row.key.length + (row.value?.length ?? 0);
    }
    // Keep even a single oversized batch recoverable via Node's readFileSync.
    check(bytes <= 1024 ** 3, "Write batch exceeds 1 GiB");
    if (this.walFd !== undefined) {
      // Flush before accepting the next batch so a maintenance failure always
      // leaves the caller's batch unapplied.
      if (
        this.memBytes >= this.bufferSize ||
        this.walBytes >= this.bufferSize * 2 ||
        this.walBytes + bytes >= 2_000_000_000
      )
        this.flush();
      const data = frameRecord(
        encodeBatch(this.sequence + 1n, rows),
        this.walBytes,
      );
      try {
        writeAll(this.walFd, data);
        if (sync) fsyncSync(this.walFd);
      } catch (e) {
        this.failed = true;
        throw new RocksDBError(
          "IOError",
          "WAL write failed. Reopen to check the outcome",
          { cause: e },
        );
      }
      this.walBytes += data.length;
    }
    for (const row of rows) this.apply(row);
    this.sequence += BigInt(rows.length);
  }

  syncWal() {
    this.writable();
    if (this.walFd === undefined) return;
    try {
      fsyncSync(this.walFd);
    } catch (cause) {
      this.failed = true;
      throw new RocksDBError(
        "IOError",
        "WAL sync failed. Reopen the database",
        { cause },
      );
    }
  }

  create(name: string) {
    this.writable();
    checkName(name);
    if (this.families.has(name))
      throw new RocksDBError("AlreadyExists", "Column family already exists");
    check(uint32(this.nextId), "Column family ID space exhausted");
    const family = new Family(this.nextId++, name);
    this.rotate([...this.families.values(), family], false);
    return family;
  }

  drop(family: Family) {
    this.writable();
    check(family.id !== 0, "The default column family is required");
    this.rotate(
      [...this.families.values()].filter((item) => item !== family),
      false,
    );
    family.detach();
  }

  flush(compact = false) {
    this.writable();
    if (this.path && (this.memBytes || compact))
      this.rotate([...this.families.values()], compact);
  }

  ingest(family: Family, rows: IterableIterator<Row>) {
    this.writable();
    this.rotate([...this.families.values()], false, { family, rows });
  }

  private rotate(
    families: Family[],
    compact: boolean,
    incoming?: { family: Family; rows: IterableIterator<Row> },
  ) {
    if (!this.path) {
      this.install(families);
      this.memBytes = families.reduce((n, f) => n + f.mem.size, 0);
      return;
    }
    const path = this.path;
    const pending: Table[] = [];
    const wal = randomUUID() + ".wal";
    const fd = openSync(join(path, wal), "wx");
    const next = new Map<Family, Table[]>();
    let compactions = 0;
    let sequence = this.sequence;
    function* count(stream: IterableIterator<Row>) {
      for (const row of stream) {
        sequence++;
        yield row;
      }
    }
    try {
      fsyncSync(fd);
      for (const family of families) {
        const sources = family.sources();
        const external =
          incoming?.family === family ? incoming.rows : undefined;
        let take = family.mem.size || external ? 1 : 0;
        let level = 0;
        if (compact) {
          take = sources.length;
          level = family.tables.at(-1)?.meta.level ?? 0;
          compactions++;
        } else if (take) {
          // Carry a full tier into the next. A tombstone must survive if an
          // older tier can still contain the key.
          while (true) {
            let end = take;
            while (family.tables[end - 1]?.meta.level === level) end++;
            if (end - take < this.trigger - 1) break;
            take = end;
            level++;
            compactions++;
          }
        }
        const tables = family.tables.slice(Math.max(0, take - 1));
        if (take) {
          const streams = sources
            .slice(0, take)
            .map((source) => source.scan({}, false));
          if (external) streams.unshift(count(external));
          const rows = mergeRows(streams, false, tables.length > 0);
          const meta = buildTable(path, rows, level, this.blockSize);
          if (meta) {
            const table = new Table(path, meta, this.cache);
            pending.push(table);
            tables.unshift(table);
          }
        }
        next.set(family, tables);
      }
      check(sequence < 1n << 56n, "Sequence number exhausted");
      publish(path, {
        version: 1,
        sequence: String(sequence),
        nextId: this.nextId,
        wal,
        families: families.map((f) => ({
          name: f.name,
          id: f.id,
          tables: next.get(f)!.map((t) => t.meta),
        })),
      });
    } catch (e) {
      closeSync(fd);
      removeObsolete(join(path, wal));
      for (const table of pending) {
        table.release();
        removeObsolete(join(path, table.meta.file));
      }
      throw e;
    }
    const oldFd = this.walFd!;
    const oldWal = this.wal;
    const obsolete = new Set(
      [...this.families.values()].flatMap((f) => f.tables),
    );
    for (const [family, tables] of next) {
      family.mem = new MemTable();
      family.tables = tables;
      for (const table of tables) obsolete.delete(table);
    }
    this.install(families);
    this.wal = wal;
    this.walFd = fd;
    this.walBytes = this.memBytes = 0;
    this.checkpointSequence = this.sequence = sequence;
    this.flushes++;
    this.compactions += compactions;
    try {
      try {
        syncDir(path);
      } finally {
        closeSync(oldFd);
        for (const table of obsolete) table.release();
      }
    } catch (e) {
      this.failed = true;
      throw new RocksDBError(
        "IOError",
        "Manifest sync failed. Reopen the database",
        { cause: e },
      );
    }
    removeObsolete(join(path, oldWal));
    for (const table of obsolete) removeObsolete(join(path, table.meta.file));
  }

  verify() {
    if (!this.path) return;
    try {
      const wal = join(this.path, this.wal);
      integrity(
        existsSync(join(this.path, CATALOG)) && existsSync(wal),
        "Missing manifest or WAL",
      );
      const m = readCatalog(this.path);
      integrity(
        m.wal === this.wal && BigInt(m.sequence) === this.checkpointSequence,
        "Manifest changed since open",
      );
      if (this.walFd !== undefined)
        integrity(sameFile(this.walFd, wal), "WAL file changed since open");
      this.replay(readFileSync(wal), false);
      for (const f of this.families.values())
        for (const t of f.tables) t.verify(this.path);
    } catch (error) {
      // Never acknowledge more writes through a handle with known damage.
      if (error instanceof RocksDBError && error.code === "Corruption")
        this.failed = true;
      throw error;
    }
  }

  checkpoint(destination: string) {
    publishCheckpoint(destination, (tmp) => {
      const families = [...this.families.values()].map((f) => {
        const table = buildTable(
          tmp,
          merge(f.sources(), {}, false),
          0,
          this.blockSize,
        );
        return { name: f.name, id: f.id, tables: table ? [table] : [] };
      });
      init(tmp, families, this.nextId, this.sequence);
    });
  }

  close() {
    for (const family of this.families.values()) {
      for (const table of family.tables) table.release();
      family.detach();
    }
    this.install([]);
    try {
      if (this.walFd !== undefined) {
        try {
          if (!this.failed) fsyncSync(this.walFd);
        } finally {
          closeSync(this.walFd);
        }
      }
    } finally {
      if (this.lockFd !== undefined) closeSync(this.lockFd);
    }
  }
}
