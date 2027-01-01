# RocksDB TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Snapshot example](README.md#read-a-snapshot)

## Store and retrieve records

- Open an in-memory database with `RocksDB.open()` or pass a directory to keep data on disk.
- Use `get` for bytes, `getText` for text and `multiGet` for a group of keys.
- Scan keys in byte order and organize related records in column families.

## Work with consistent views

- Apply a `WriteBatch` in one call, including writes across column families.
- Use a snapshot for repeatable reads and an iterator to explore a range.
- Group changes in a transaction and commit them together.

## Manage local files

- Flush writes, compact the store or create a checkpoint in another directory.
- Read and write sorted table files with `readSstFile` and `writeSstFile`.
- Use the [native reference checks](GUIDE.md#verification) to compare reads, scans, recovery and file exchange with RocksDB.
