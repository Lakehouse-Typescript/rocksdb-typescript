#!/usr/bin/env node
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { RocksDB, WriteBatch } from "./index.js";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName =
  invokedName === "rocksdb-typescript" ? invokedName : "rocksdb-ts";

const help = `Usage: ${cliName} --db=DIR [options] COMMAND [arguments]

  put KEY VALUE                  get KEY
  batchput KEY VALUE [...]       multiget KEY [...]
  delete KEY                     delete_range BEGIN END
  scan [--from=KEY] [--to=KEY] [--prefix=KEY] [--max_keys=N] [--reverse] [--no_value]
  list_column_families           create_column_family NAME
  drop_column_family NAME        checkpoint DIR
  export_native DIR              export_sst FILE
  ingest FILE                    stats
  flush                          compact
  verify

  --create_if_missing  Create a database on the first write
  --column_family=NAME Use a named column family (default: default)
  --hex                Use hexadecimal keys and values, e.g. 0x00FF
  --key_hex            Use hexadecimal keys, including range bounds
  --value_hex          Use hexadecimal values
  --version            Print the installed version
  --help, -h           Show this help

Ranges include the start and exclude the end. Use -- before arguments
that start with a dash. Plain keys and values use UTF-8.

Example:
  ${cliName} --db=./data scan --prefix=order: --max_keys=10`;

function decode(text: string, hex: boolean): Buffer {
  if (!hex) return Buffer.from(text);
  if (!/^0x(?:[0-9a-fA-F]{2})*$/.test(text)) {
    throw new Error(
      "Invalid hex input. Use 0x followed by pairs of hex digits.",
    );
  }
  return Buffer.from(text.slice(2), "hex");
}

function format(bytes: Buffer, hex: boolean): string {
  return hex ? "0x" + bytes.toString("hex").toUpperCase() : bytes.toString();
}

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      db: { type: "string" },
      create_if_missing: { type: "boolean" },
      column_family: { type: "string" },
      hex: { type: "boolean" },
      key_hex: { type: "boolean" },
      value_hex: { type: "boolean" },
      from: { type: "string" },
      to: { type: "string" },
      prefix: { type: "string" },
      max_keys: { type: "string" },
      reverse: { type: "boolean" },
      no_value: { type: "boolean" },
      version: { type: "boolean" },
      help: { type: "boolean", short: "h" },
    },
  });
  const [command, ...args] = positionals;
  if (values.version) {
    const pkg = new URL("../package.json", import.meta.url);
    console.log(JSON.parse(readFileSync(pkg, "utf8")).version);
    return;
  }
  if (values.help || command === "help" || process.argv.length === 2) {
    console.log(help);
    return;
  }
  if (!command) throw new Error("Specify a command.");
  const path = values.db;
  if (!path) throw new Error("Specify --db=DIR.");
  if (
    command !== "scan" &&
    (values.from !== undefined ||
      values.to !== undefined ||
      values.prefix !== undefined ||
      values.max_keys !== undefined ||
      values.reverse ||
      values.no_value)
  ) {
    throw new Error("Range and scan options require the scan command.");
  }
  const name = values.column_family ?? "default";
  const keyHex = !!(values.hex || values.key_hex);
  const valueHex = !!(values.hex || values.value_hex);
  const key = (input: string) => decode(input, keyHex);
  const value = (input: string) => decode(input, valueHex);
  const row = (k: Buffer, v: Buffer) =>
    `${format(k, keyHex)} ==> ${format(v, valueHex)}`;
  function expect(count: number) {
    if (args.length !== count) {
      throw new Error(
        `${command} expects ${count} argument${count === 1 ? "" : "s"}.`,
      );
    }
  }

  // Validate the full request before a write can create the database.
  const run = async (
    mode: "query" | "write" | "export" | "verify",
    execute: (db: RocksDB) => unknown,
  ) => {
    const readOnly = mode !== "write";
    const db = RocksDB.open(path, {
      readOnly,
      createIfMissing: !readOnly && !!values.create_if_missing,
    });
    try {
      await execute(db);
    } finally {
      db.close();
    }
    if (mode !== "query") console.log("OK");
  };

  switch (command) {
    case "put": {
      expect(2);
      const k = key(args[0]!);
      const v = value(args[1]!);
      return run("write", (db) => db.columnFamily(name).put(k, v));
    }
    case "batchput": {
      if (!args.length || args.length % 2)
        throw new Error("batchput expects key-value pairs.");
      const batch = new WriteBatch();
      for (let i = 0; i < args.length; i += 2) {
        batch.put(key(args[i]!), value(args[i + 1]!), name);
      }
      return run("write", (db) => db.write(batch));
    }
    case "delete": {
      expect(1);
      const k = key(args[0]!);
      return run("write", (db) => db.columnFamily(name).delete(k));
    }
    case "deleterange":
    case "delete_range": {
      expect(2);
      const start = key(args[0]!);
      const end = key(args[1]!);
      if (start.compare(end) > 0) throw new Error("Range start exceeds end.");
      return run("write", (db) =>
        db.columnFamily(name).deleteRange(start, end),
      );
    }
    case "get": {
      expect(1);
      const k = key(args[0]!);
      return run("query", (db) => {
        const found = db.columnFamily(name).get(k);
        console.log(
          found === undefined ? "Key not found" : format(found, valueHex),
        );
      });
    }
    case "multi_get":
    case "multiget": {
      if (!args.length) throw new Error("multiget expects at least one key.");
      const keys = args.map(key);
      return run("query", (db) => {
        db.columnFamily(name)
          .multiGet(keys)
          .forEach((found, i) => {
            const k = keys[i]!;
            console.log(
              found === undefined
                ? `Key not found: ${format(k, keyHex)}`
                : row(k, found),
            );
          });
      });
    }
    case "scan": {
      expect(0);
      if (
        values.max_keys !== undefined &&
        (!/^\d+$/.test(values.max_keys) ||
          !Number.isSafeInteger(Number(values.max_keys)))
      ) {
        throw new Error("--max_keys expects a non-negative integer.");
      }
      const options = {
        ...(values.from !== undefined && { gte: key(values.from) }),
        ...(values.to !== undefined && { lt: key(values.to) }),
        ...(values.prefix !== undefined && { prefix: key(values.prefix) }),
        ...(values.max_keys !== undefined && {
          limit: Number(values.max_keys),
        }),
        reverse: !!values.reverse,
      };
      return run("query", async (db) => {
        for (const [k, v] of db.columnFamily(name).iterator(options)) {
          const line = values.no_value ? format(k, keyHex) : row(k, v);
          if (!process.stdout.write(line + "\n"))
            await once(process.stdout, "drain");
        }
      });
    }
    case "list_column_families":
      expect(0);
      return run("query", (db) =>
        console.log(db.listColumnFamilies().join("\n")),
      );
    case "create_column_family":
      expect(1);
      return run("write", (db) => db.createColumnFamily(args[0]!));
    case "drop_column_family":
      expect(1);
      return run("write", (db) => db.dropColumnFamily(args[0]!));
    case "flush":
      expect(0);
      return run("write", (db) => db.flush());
    case "compact":
      expect(0);
      return run("write", (db) => db.compactRange());
    case "checkpoint":
      expect(1);
      return run("export", (db) => db.checkpoint(args[0]!));
    case "export_native":
      expect(1);
      return run("export", (db) => db.exportNative(args[0]!));
    case "export_sst":
      expect(1);
      return run("export", (db) => db.columnFamily(name).exportSst(args[0]!));
    case "ingest_extern_sst":
    case "ingest":
      expect(1);
      return run("write", (db) =>
        db.columnFamily(name).ingestExternalFile(args[0]!),
      );
    case "stats":
      expect(0);
      return run("query", (db) =>
        console.log(
          JSON.stringify(
            db.stats(),
            (_, v) => (typeof v === "bigint" ? v.toString() : v),
            2,
          ),
        ),
      );
    case "checkconsistency":
    case "verify":
      expect(0);
      return run("verify", (db) => db.verifyChecksum());
    default:
      throw new Error(`Unknown command "${command}".`);
  }
}

function report(error: unknown) {
  if ((error as NodeJS.ErrnoException)?.code === "EPIPE") return;
  let message = error instanceof Error ? error.message : String(error);
  if (
    error instanceof TypeError &&
    "code" in error &&
    String(error.code).startsWith("ERR_PARSE_ARGS_")
  ) {
    message = `${message.split(". To specify a positional argument")[0]}\nRun ${cliName} --help for usage.`;
  }
  console.error(`${cliName}:`, message);
  process.exitCode = 1;
}

process.stdout.on("error", report);
main().catch(report);
