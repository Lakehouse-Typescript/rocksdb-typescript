import { bytes, check, type Bytes } from "./common.js";
import type { ColumnFamily } from "./db.js";

export type FamilyRef = string | ColumnFamily;

type Operation =
  | { kind: "put" | "merge"; family: FamilyRef; key: Buffer; value: Buffer }
  | { kind: "delete"; family: FamilyRef; key: Buffer }
  | { kind: "range"; family: FamilyRef; key: Buffer; end: Buffer };

export const operations = Symbol("operations");

export class WriteBatch {
  /** @internal */
  readonly [operations]: Operation[] = [];
  private readonly savepoints: number[] = [];

  get count() {
    return this[operations].length;
  }

  put(key: Bytes, value: Bytes, family: FamilyRef = "default") {
    this[operations].push({
      kind: "put",
      family,
      key: bytes(key),
      value: bytes(value),
    });
    return this;
  }

  delete(key: Bytes, family: FamilyRef = "default") {
    this[operations].push({ kind: "delete", family, key: bytes(key) });
    return this;
  }

  deleteRange(start: Bytes, end: Bytes, family: FamilyRef = "default") {
    const key = bytes(start),
      until = bytes(end);
    check(key.compare(until) <= 0, "Range start exceeds end");
    this[operations].push({ kind: "range", family, key, end: until });
    return this;
  }

  merge(key: Bytes, value: Bytes, family: FamilyRef = "default") {
    this[operations].push({
      kind: "merge",
      family,
      key: bytes(key),
      value: bytes(value),
    });
    return this;
  }

  clear() {
    this[operations].length = 0;
    this.savepoints.length = 0;
    return this;
  }

  setSavePoint() {
    this.savepoints.push(this.count);
    return this;
  }

  rollbackToSavePoint() {
    const count = this.savepoints.pop();
    check(count !== undefined, "No savepoint to roll back to");
    this[operations].length = count;
    return this;
  }

  popSavePoint() {
    check(this.savepoints.pop() !== undefined, "No savepoint to pop");
    return this;
  }
}
