import {
  closeSync,
  fstatSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { check, RocksDBError } from "./common.js";

// An open descriptor still reads the old inode after an atomic replacement.
export function sameFile(fd: number, path: string) {
  const opened = fstatSync(fd, { bigint: true });
  const named = statSync(path, { bigint: true, throwIfNoEntry: false });
  return named?.dev === opened.dev && named.ino === opened.ino;
}

export function syncDir(path: string): void {
  if (process.platform === "win32") return;
  const fd = openSync(path, "r");
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

export function publishCheckpoint(
  destination: string,
  build: (stage: string) => void,
): void {
  check(
    typeof destination === "string" &&
      destination.length > 0 &&
      !destination.includes("\0"),
    "Expected a destination directory",
  );
  const target = resolve(destination);
  const parent = dirname(target);
  let stage: string | undefined;
  try {
    if (lstatSync(target, { throwIfNoEntry: false })) {
      throw new RocksDBError(
        "AlreadyExists",
        `Destination already exists: ${target}`,
      );
    }
    mkdirSync(parent, { recursive: true });
    stage = mkdtempSync(join(parent, ".rocksdb-checkpoint-"));
    build(stage);
    syncDir(stage);
    // POSIX rename can replace an existing empty directory. Reserve the name
    // first so even a concurrent export will leave that directory untouched.
    if (process.platform !== "win32") mkdirSync(target);
    try {
      renameSync(stage, target);
    } catch (error) {
      if (process.platform !== "win32") rmdirSync(target);
      throw error;
    }
    stage = undefined;
    syncDir(parent);
  } catch (cause) {
    if (cause instanceof RocksDBError) throw cause;
    if ((cause as NodeJS.ErrnoException)?.code === "EEXIST") {
      throw new RocksDBError(
        "AlreadyExists",
        `Destination already exists: ${target}`,
        { cause },
      );
    }
    throw new RocksDBError(
      "IOError",
      `Could not create checkpoint at ${target}`,
      { cause },
    );
  } finally {
    if (stage) rmSync(stage, { recursive: true, force: true });
  }
}
