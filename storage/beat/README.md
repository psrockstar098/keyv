# @keyv/beat

> BEAT storage adapter for Keyv. The embedded mode runs a prebuilt Zig engine in your process. The remote mode connects to a BEAT server for a shared cache.

## Install

```shell
npm install --save keyv @keyv/beat
```

You do not install Zig. The package ships a prebuilt native engine for each platform.

## Usage

Embedded mode is the default. It needs no server.

```js
import Keyv from "keyv";
import KeyvBeat from "@keyv/beat";

const keyv = new Keyv({ store: new KeyvBeat() });
await keyv.set("foo", "bar");
console.log(await keyv.get("foo"));
```

Remote mode shares one BEAT server across processes and machines. It needs the `beat-js` package.

```shell
npm install --save beat-js
```

```js
const keyv = new Keyv({ store: new KeyvBeat("beat://127.0.0.1:5555") });
```

## Using createKeyv

```js
import { createKeyv } from "@keyv/beat";

const keyv = createKeyv();
const shared = createKeyv("beat://127.0.0.1:5555");
```

## How it works

- In embedded mode, Keyv core passes primitive values (string, number, boolean, null) to the engine without JSON serialization. The engine stores the typed value in a sharded hash map in Zig.
- Other values use the normal Keyv serialization. The engine stores that string as-is.
- In remote mode, every value uses the normal Keyv serialization, because other clients can read the shared server.
- Each operation makes one call from JavaScript to native code.
- The engine packs each key and value in a per-shard slab. It uses no malloc call per entry. The hash table grows by 1.25x at a load factor of 0.8, so it stays small at scale.
- `getMany`, `setMany`, `hasMany`, and `deleteMany` send the full batch in that one call.
- The engine enforces the absolute `expires` time on each read. It also removes expired entries in `clear()` and `clearExpired()`.
- Namespaces use the `namespace::key` form, as in `@keyv/redis`. With no namespace, `clear()` and `iterator()` touch only keys with no separator. Set `noNamespaceAffectsAll: true` to change that rule.

## Options

- `embedded` — Run the embedded engine. The default is `true` when you give no remote address or client.
- `uri`, `host`, `port` — Remote BEAT server address. A `beat://host:port` string as the first argument also selects remote mode.
- `client` — A connected BEAT client for remote mode.
- `createClient` — A factory that returns a connected BEAT client.
- `connectOptions` — Extra options for the `beat-js` connect function.
- `namespace` — Namespace prefix. Keyv core sets this value.
- `namespaceSeparator` — Separator between the namespace and the key. The default is `::`.
- `noNamespaceAffectsAll` — With no namespace, touch every key in `clear()` and `iterator()`. The default is `false`.
- `throwOnErrors` — Throw on errors. With `false`, the adapter emits `error` and returns the empty result. The default is `true`.
- `shards` — Embedded engine shard count, from 1 to 1024. The default is `64`.
- `maxEntries` — Maximum embedded entries. `0` means no limit. At the limit, the engine evicts with a clock hand. It prefers an expired entry near the hand. The default is `0`.
- `batchSize` — Keys per remote batch chunk, from 1 to 10000. The default is `1000`.
- `clearBatchSize` — Keys per remote scan page, from 1 to 10000. The default is `1000`.
- `durability` — Remote write durability level, from 0 to 3.
- `clearExpiredInterval` — Interval in milliseconds for the removal of expired entries. `0` turns the timer off. The default is `0`.
- `nativePath` — Path to a custom native `.node` file for embedded mode.

## Methods

The adapter implements the full Keyv storage contract: `get`, `getMany`, `set`, `setMany`, `delete`, `deleteMany`, `has`, `hasMany`, `clear`, `iterator`, and `disconnect`. It also has `clearExpired()`, `stats()` for the embedded engine, and `getClient()` for remote mode.

## Limits

- Embedded data lives in process memory. It does not survive a restart. Use remote mode for a shared or durable cache.
- Native calls are synchronous. One JavaScript thread runs one operation at a time. Batch methods and worker threads give the scale path. Shards keep the engine correct when worker threads share one handle.
- Keyv core serialization sets the sequential speed through a `Keyv` instance. Batch methods remove most of that cost per key.
- Remote expiry uses the BEAT `ttl_ms` limit of about 24.8 days. A later deadline stores with no native expiry. Keyv core still hides the value after the deadline.
- Prebuilds ship for `linux-x64`, `linux-arm64`, `darwin-arm64`, `darwin-x64`, and `win32-x64`. On a different platform, use remote mode or build the engine with `pnpm build:native`. That build needs Zig 0.17.1.

## Benchmarks

Run `pnpm benchmark`. It measures 200,000 operations at 100,000 keys with 256-byte values. It reports the raw native engine, a JavaScript `Map` through Keyv core, the adapter direct, and the adapter through Keyv core. Each line has operations per second, RSS change, and CPU time per 100,000 operations.

## License

MIT
