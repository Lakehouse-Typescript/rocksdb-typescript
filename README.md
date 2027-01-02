# RocksDB TypeScript - Atomic writes and snapshots in a local key-value store

Write related key-value pairs in one atomic batch, then take a snapshot to keep reading that version as the data changes. The Node.js library works in memory or on disk. You can reopen the same directory from the CLI.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/rocksdb-typescript/blob/main/FEATURES.md) · [Guide](GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

For the on-disk example, use a local Linux filesystem with `flock` installed. For the [in-memory snapshot](#read-a-snapshot), just run the first two commands.

From the repository root, write two orders to a new `shop` directory and scan their shared prefix.

```sh
npm ci
npm run build
node dist/cli.js --db=shop --create_if_missing batchput order:2 Paris order:1 Oslo
node dist/cli.js --db=shop scan --prefix=order:
```

The batch wrote `order:2` first. The scan returns `order:1` first because it sorts keys by their bytes.

```text
order:1 ==> Oslo
order:2 ==> Paris
```

## Read a snapshot

Save this as `snapshot.mjs` in the repository root and run `node snapshot.mjs` after the build. The snapshot still says Oslo after the order’s destination changes to Paris.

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

The TypeScript engine has its own directory format. Choose how to share the data based on what will read it.

- Use `db.checkpoint(path)` to make a copy for the TypeScript engine.
- Use `db.exportNative(path)` to create a fresh directory for native RocksDB.
- Exchange sorted data in either direction with external SST files.

The [storage guide](GUIDE.md) covers durability, locking, transactions, scans and file exchange.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `rocksdb-ts`.

With the quick start’s `shop` directory, run `node dist/cli.js --db=shop scan --prefix=order: --max_keys=1`. Compare the first matching key with the complete prefix scan.

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/orders.mjs). Compare the original destination, Oslo, with the updated destination, Rome.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `rocksdb-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `rocksdb-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/rocksdb-ts" --version
```

## Development

Run `npm test` for the local suite. Use `npm pack` to build an installable archive and `npm run test:package` to exercise the library, declarations and both CLI names in a fresh project.
