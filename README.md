# RocksDB TypeScript — Ordered key-value storage for Node.js

Store byte keys in memory or on disk, apply a batch of writes together and read a consistent snapshot while new values arrive. The CLI and TypeScript library share the same local store.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](FEATURES.md) · [Guide](GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs)

## Quick start

Use Node.js 22.15+ and a local Linux filesystem with the `flock` utility for persistent databases. The in-memory API runs directly in Node.js.

From the repository root, write two orders to a new `shop` directory and scan their shared prefix.

```sh
npm ci
npm run build
node dist/cli.js --db=shop --create_if_missing batchput order:2 Paris order:1 Oslo
node dist/cli.js --db=shop scan --prefix=order:
```

The scan returns the orders in byte order.

```text
order:1 ==> Oslo
order:2 ==> Paris
```

## Read a snapshot

Save this as `snapshot.mjs` in the built checkout and run `node snapshot.mjs`. The snapshot keeps the original destination while the current view shows the update.

```js
import { RocksDB } from 'rocksdb-typescript';

const db = RocksDB.open();
try {
  db.put('order:1', 'Oslo');
  const before = db.snapshot();
  try {
    db.put('order:1', 'Paris');
    console.log(db.getText('order:1', { snapshot: before })); // Oslo
    console.log(db.getText('order:1')); // Paris
  } finally {
    before.close();
  }
} finally {
  db.close();
}
```

## Persist and exchange data

Run [the orders example](examples/orders.mjs) with `node examples/orders.mjs`. It updates a destination and its audit record together, then reopens a checkpoint to verify the result.

The TypeScript engine uses its own working directory format. Use `db.checkpoint(path)` for a TypeScript copy, `db.exportNative(path)` for a fresh directory that native RocksDB can open, and external SST files to move sorted data in either direction. The [storage guide](GUIDE.md) covers durability, locking, transactions, scans and file exchange.

## Development

Run `npm test` for the local suite. Use `npm pack` to build an installable archive and `npm run test:package` to exercise the library, declarations and both CLI names in a fresh project.
