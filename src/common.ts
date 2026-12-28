export type Bytes = string | Uint8Array;

export type ErrorCode =
  | "InvalidArgument"
  | "NotFound"
  | "AlreadyExists"
  | "Busy"
  | "Closed"
  | "Corruption"
  | "NotSupported"
  | "IOError"
  | "ReadOnly"
  | "Conflict";

export class RocksDBError extends Error {
  override readonly name = "RocksDBError";

  constructor(
    readonly code: ErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

export function bytes(input: Bytes): Buffer {
  if (typeof input === "string") return Buffer.from(input);
  if (input instanceof Uint8Array) return Buffer.from(input);
  throw new RocksDBError("InvalidArgument", "Expected a string or Uint8Array");
}

export function check(ok: unknown, message: string): asserts ok {
  if (!ok) throw new RocksDBError("InvalidArgument", message);
}

export function integrity(ok: unknown, message: string): asserts ok {
  if (!ok) throw new RocksDBError("Corruption", message);
}
