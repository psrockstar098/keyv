import { Hookified } from "hookified";
import { type KeyvStorageCapability, keyvStorageCapability } from "../../capabilities.js";
import type { KeyvStorageAdapter, KeyvStorageGetResult } from "../../types/adapters.js";
import type { KeyvStorageEntry } from "../../types/keyv.js";
import { type BeatKind, type BeatNative, loadNative } from "./native.js";
import { BeatRemote } from "./remote.js";
import type { BeatClientLike, KeyvBeatOptions, KeyvBeatStats } from "./types.js";

const maxTimerDelay = 2_147_483_647;

const clientMethods = [
	"get",
	"set",
	"setEx",
	"del",
	"mGet",
	"mSet",
	"ttl",
	"batch",
	"scanPage",
	"close",
] as const;

function isClientLike(value: unknown): value is BeatClientLike {
	return (
		value !== null &&
		typeof value === "object" &&
		clientMethods.every(
			(method) => typeof (value as Record<string, unknown>)[method] === "function",
		)
	);
}

function assertClientLike(value: unknown): void {
	if (!isClientLike(value)) {
		throw new TypeError(`keyv: client must implement ${clientMethods.join(", ")}`);
	}
}

function parseUri(uri: string): { host?: string; port?: number } {
	if (typeof uri !== "string" || /\s/.test(uri)) {
		throw new TypeError(`keyv: bad address ${String(uri)}`);
	}

	// Drop the scheme and any path, query, or fragment.
	const address = uri.replace(/^beat:\/\//i, "").split(/[/?#]/, 1)[0];
	if (address.includes("@")) {
		throw new TypeError(`keyv: bad address ${uri}`);
	}
	let host = address;
	let port: number | undefined;
	if (address.startsWith("[")) {
		// Bracket form: [::1] or [::1]:5555. The host for the
		// client is the bare IPv6 address, without brackets.
		const close = address.indexOf("]");
		if (close < 0) {
			throw new TypeError(`keyv: bad address ${uri}`);
		}

		host = address.slice(1, close);
		const rest = address.slice(close + 1);
		if (rest.startsWith(":")) {
			port = Number(rest.slice(1));
		} else if (rest !== "") {
			throw new TypeError(`keyv: bad address ${uri}`);
		}
	} else if ((address.match(/:/g) ?? []).length === 1) {
		const colon = address.indexOf(":");
		host = address.slice(0, colon);
		port = Number(address.slice(colon + 1));
	}
	// A bare IPv6 address has many colons and no port part.

	if (!host) {
		throw new TypeError(`keyv: bad address ${uri}`);
	}

	if (port !== undefined && (!Number.isInteger(port) || port < 1 || port > 65_535)) {
		throw new TypeError(`keyv: bad port in address ${uri}`);
	}

	return port === undefined ? { host } : { host, port };
}

/**
 * Convert an absolute `expires` time to the native form.
 * `0` means no expiry in the engine, so an expiry at or
 * before the epoch becomes `1`, a time in the past. The
 * engine then deletes the key. A non-finite expiry means
 * no expiry, as in Keyv core.
 */
function nativeExpires(expires: number | undefined): number {
	if (expires === undefined || !Number.isFinite(expires)) {
		return 0;
	}

	return expires <= 0 ? 1 : Math.ceil(expires);
}

/** Reject a string that UTF-8 storage cannot hold exact. */
function assertWellFormed(text: string, what: string): void {
	if (!text.isWellFormed()) {
		throw new TypeError(`keyv: ${what} has a lone surrogate and cannot store exact`);
	}
}

/**
 * BEAT storage adapter for Keyv.
 *
 * Embedded mode is the default. It runs a prebuilt Zig engine in
 * this process, so no server and no Zig install are necessary.
 * Remote mode connects to a BEAT server for a shared cache.
 *
 * @example
 * ```ts
 * import Keyv from "keyv";
 *  *
 * const keyv = new Keyv(); // embedded BEAT by default
 * const shared = new Keyv({ store: new KeyvBeat("beat://127.0.0.1:5555") });
 * ```
 */
export class KeyvBeat extends Hookified implements KeyvStorageAdapter {
	private _namespace?: string;
	private _namespaceSeparator = "::";
	private _noNamespaceAffectsAll = false;
	private _throwOnErrors = true;
	private _embedded = true;
	private _native: BeatNative | undefined;
	private _handle: number | undefined;
	private _remote: BeatRemote | undefined;
	private _clearExpiredInterval = 0;
	private _clearExpiredTimer: ReturnType<typeof setInterval> | undefined;
	private _closed = false;
	private _capabilities: KeyvStorageCapability | undefined;
	// Hot closures for embedded mode with no namespace. They capture
	// the native functions and handle, so a get or set needs no
	// property walks. Namespace and disconnect clear them.
	private _fastGet: ((key: string) => unknown) | undefined;
	private _fastSetString: ((key: string, value: string) => boolean) | undefined;
	// Reused setMany scratch. The native call is synchronous, so one
	// batch at a time uses these arrays.
	private _batchKeys: string[] = [];
	private _batchValues: string[] = [];
	private _batchKinds = new Uint8Array(0);
	private _batchExpires = new Float64Array(0);
	private _batchBusy = false;
	private _shards = 64;
	public readonly ready: Promise<void>;

	constructor(connect?: string | BeatClientLike | KeyvBeatOptions, options: KeyvBeatOptions = {}) {
		super({ throwOnEmptyListeners: false });

		let merged: KeyvBeatOptions = { ...options };
		if (typeof connect === "string") {
			merged = { ...parseUri(connect), ...merged, embedded: merged.embedded ?? false };
		} else if (isClientLike(connect)) {
			merged = { ...merged, client: connect, embedded: false };
		} else if (
			connect !== null &&
			typeof connect === "object" &&
			clientMethods.some(
				(method) => typeof (connect as Record<string, unknown>)[method] === "function",
			)
		) {
			// A partial client is a caller error. It must not
			// fall through to embedded mode in silence.
			assertClientLike(connect);
		} else if (connect) {
			merged = { ...connect, ...merged };
		}

		if (merged.namespace !== undefined && typeof merged.namespace !== "string") {
			throw new TypeError("keyv: namespace must be a string");
		}

		if (merged.embedded !== undefined && typeof merged.embedded !== "boolean") {
			throw new TypeError("keyv: embedded must be a boolean");
		}

		if (merged.client !== undefined) {
			assertClientLike(merged.client);
		}

		if (merged.createClient !== undefined && typeof merged.createClient !== "function") {
			throw new TypeError("keyv: createClient must be a function");
		}

		if (
			merged.connectOptions !== undefined &&
			(merged.connectOptions === null ||
				typeof merged.connectOptions !== "object" ||
				Array.isArray(merged.connectOptions))
		) {
			throw new TypeError("keyv: connectOptions must be an object");
		}

		if (merged.nativePath !== undefined && typeof merged.nativePath !== "string") {
			throw new TypeError("keyv: nativePath must be a string");
		}

		this._namespace = merged.namespace;
		if (merged.namespaceSeparator !== undefined) {
			if (typeof merged.namespaceSeparator !== "string" || merged.namespaceSeparator === "") {
				throw new TypeError("keyv: namespaceSeparator must not be empty");
			}

			this._namespaceSeparator = merged.namespaceSeparator;
		}

		this._noNamespaceAffectsAll = merged.noNamespaceAffectsAll ?? false;
		this._throwOnErrors = merged.throwOnErrors ?? true;
		this._clearExpiredInterval = merged.clearExpiredInterval ?? 0;
		if (!Number.isFinite(this._clearExpiredInterval) || this._clearExpiredInterval < 0) {
			throw new TypeError("keyv: clearExpiredInterval must be 0 or more");
		}

		const batchSize = merged.batchSize ?? 1000;
		const clearBatchSize = merged.clearBatchSize ?? 1000;
		for (const [name, value] of [
			["batchSize", batchSize],
			["clearBatchSize", clearBatchSize],
		] as const) {
			if (!Number.isInteger(value) || value < 1 || value > 10_000) {
				throw new TypeError(`keyv: ${name} must be from 1 to 10000`);
			}
		}

		if (
			merged.durability !== undefined &&
			(!Number.isInteger(merged.durability) || merged.durability < 0 || merged.durability > 3)
		) {
			throw new TypeError("keyv: durability must be from 0 to 3");
		}

		this._embedded =
			merged.embedded ??
			!(merged.uri || merged.host || merged.port || merged.client || merged.createClient);

		if (this._embedded) {
			const shards = merged.shards ?? 64;
			if (!Number.isInteger(shards) || shards < 1 || shards > 1024) {
				throw new TypeError("keyv: shards must be from 1 to 1024");
			}

			const maxEntries = merged.maxEntries ?? 0;
			if (!Number.isSafeInteger(maxEntries) || maxEntries < 0) {
				throw new TypeError("keyv: maxEntries must be 0 or more");
			}

			this._shards = shards;
			this._native = loadNative(merged.nativePath);
			this._handle = this._native.create(shards, maxEntries);
			this.refreshFastPaths();
			this.ready = Promise.resolve();
		} else {
			const uriParts = merged.uri ? parseUri(merged.uri) : {};
			const host = merged.host ?? uriParts.host ?? "127.0.0.1";
			const port = merged.port ?? uriParts.port ?? 5555;
			if (typeof host !== "string" || !host || /[\s/@]/.test(host)) {
				throw new TypeError("keyv: host must be a host name or address");
			}

			if (!Number.isInteger(port) || port < 1 || port > 65_535) {
				throw new TypeError("keyv: port must be from 1 to 65535");
			}
			this._remote = new BeatRemote({
				client: merged.client,
				batchSize,
				clearBatchSize,
				durability: merged.durability,
				// A supplied client with no factory has no second
				// connect path. Do not load beat-js behind it.
				connect:
					merged.client && !merged.createClient
						? undefined
						: async () => {
								if (merged.createClient) {
									return merged.createClient();
								}

								// beat-js is an optional peer for remote mode only.
								// Embedded mode has no client dependency.
								const specifier = "beat-js";
								const beat = (await import(/* @vite-ignore */ specifier).catch(() => {
									throw new Error(
										"keyv: remote mode needs the beat-js package. Install beat-js, " +
											"pass a client, or use embedded mode.",
									);
								})) as {
									connectV2: (options: Record<string, unknown>) => Promise<BeatClientLike>;
								};
								return beat.connectV2({
									host,
									port,
									autoReconnect: true,
									autoBatch: false,
									clientName: "keyv-beat",
									...merged.connectOptions,
									decode: "utf8",
								});
							},
			});
			this.ready = Promise.resolve();
		}

		this.ready.catch(() => {});
		this.startClearExpiredTimer();
	}

	/**
	 * Declare the v6 absolute `expires` storage contract. Embedded mode
	 * also declares the opaque-envelope capability: the engine is private
	 * to this adapter, so primitive values store without serialization.
	 * Remote mode stores serialized strings, like other shared backends.
	 */
	public get capabilities(): KeyvStorageCapability {
		this._capabilities ??= keyvStorageCapability(this, { envelope: this._embedded });
		return this._capabilities;
	}

	public get namespace(): string | undefined {
		return this._namespace;
	}

	public set namespace(value: string | undefined) {
		if (value !== undefined && typeof value !== "string") {
			throw new TypeError("keyv: namespace must be a string");
		}

		this._namespace = value;
		this.refreshFastPaths();
	}

	private refreshFastPaths(): void {
		if (this._native && this._handle !== undefined && !this._namespace && !this._closed) {
			const native = this._native;
			const handle = this._handle;
			this._fastGet = (key) => native.getEnvelope(handle, key);
			this._fastSetString = (key, value) => native.setString(handle, key, value);
		} else {
			this._fastGet = undefined;
			this._fastSetString = undefined;
		}
	}

	/** Wrap a native envelope result for Keyv core. */
	private static wrapEnvelope<Value>(raw: unknown): KeyvStorageGetResult<Value> {
		// A plain string is a primitive string value. A Buffer is a
		// serialized row. An object is a primitive envelope already.
		if (typeof raw === "string") {
			return { value: raw } as KeyvStorageGetResult<Value>;
		}

		if (ArrayBuffer.isView(raw)) {
			return new TextDecoder().decode(raw as Uint8Array) as KeyvStorageGetResult<Value>;
		}

		return raw as KeyvStorageGetResult<Value>;
	}

	public get namespaceSeparator(): string {
		return this._namespaceSeparator;
	}

	public set namespaceSeparator(value: string) {
		if (typeof value !== "string" || value === "") {
			throw new TypeError("keyv: namespaceSeparator must not be empty");
		}

		this._namespaceSeparator = value;
	}

	public get embedded(): boolean {
		return this._embedded;
	}

	public get noNamespaceAffectsAll(): boolean {
		return this._noNamespaceAffectsAll;
	}

	public set noNamespaceAffectsAll(value: boolean) {
		this._noNamespaceAffectsAll = value;
	}

	public get throwOnErrors(): boolean {
		return this._throwOnErrors;
	}

	public set throwOnErrors(value: boolean) {
		this._throwOnErrors = value;
	}

	public get clearExpiredInterval(): number {
		return this._clearExpiredInterval;
	}

	public set clearExpiredInterval(value: number) {
		if (!Number.isFinite(value) || value < 0) {
			throw new TypeError("keyv: clearExpiredInterval must be 0 or more");
		}

		this._clearExpiredInterval = value;
		this.startClearExpiredTimer();
	}

	/** Embedded engine statistics. Remote mode returns `undefined`. */
	public stats(): KeyvBeatStats | undefined {
		if (!this._native || this._handle === undefined) {
			return undefined;
		}

		return this._native.stats(this._handle);
	}

	public createKeyPrefix(key: string, namespace = this._namespace): string {
		return namespace ? `${namespace}${this._namespaceSeparator}${key}` : key;
	}

	public getKeyWithoutPrefix(key: string, namespace = this._namespace): string {
		if (namespace) {
			const prefix = `${namespace}${this._namespaceSeparator}`;
			if (key.startsWith(prefix)) {
				return key.slice(prefix.length);
			}
		}

		return key;
	}

	private inScope(key: string): boolean {
		if (this._namespace) {
			return key.startsWith(`${this._namespace}${this._namespaceSeparator}`);
		}

		if (this._noNamespaceAffectsAll) {
			return true;
		}

		return !key.includes(this._namespaceSeparator);
	}

	private scopePrefix(): string {
		return this._namespace ? `${this._namespace}${this._namespaceSeparator}` : "";
	}

	private assertOpen(): void {
		if (this._closed) {
			throw new Error("keyv: adapter is disconnected");
		}
	}

	private fail<T>(error: unknown, fallback: T): T {
		if (this._throwOnErrors) {
			throw error;
		}

		this.emit("error", error);
		return fallback;
	}

	private static stringValue(value: unknown): string {
		if (typeof value === "string") {
			assertWellFormed(value, "value");
			return value;
		}

		if (ArrayBuffer.isView(value)) {
			return new TextDecoder().decode(value as Uint8Array);
		}

		throw new TypeError("keyv: value must be a string at the storage boundary");
	}

	/**
	 * Split a stored value into text plus kind. A string is a serialized
	 * envelope (kind 0, stored through the plain path). A primitive
	 * envelope object stores its value directly with a kind tag.
	 */
	private static encodeValue(value: unknown): {
		text: string;
		kind: BeatKind | 0;
		expires?: number;
	} {
		if (typeof value === "string" || ArrayBuffer.isView(value)) {
			return { text: KeyvBeat.stringValue(value), kind: 0 };
		}

		if (value !== null && typeof value === "object" && "value" in value) {
			const inner = (value as { value: unknown }).value;
			const expires = (value as { expires?: number }).expires;
			if (typeof inner === "string") {
				assertWellFormed(inner, "value");
				return { text: inner, kind: 1, expires };
			}

			if (typeof inner === "number" && Number.isFinite(inner)) {
				// String(-0) is "0". Keep the sign in the text.
				return { text: Object.is(inner, -0) ? "-0" : String(inner), kind: 2, expires };
			}

			if (typeof inner === "boolean") {
				return { text: inner ? "true" : "false", kind: 3, expires };
			}

			if (inner === null) {
				return { text: "", kind: 4, expires };
			}
		}

		// A non-primitive envelope (serialization off) stores as JSON text.
		if (value !== null && typeof value === "object" && "value" in value) {
			return {
				text: JSON.stringify(value),
				kind: 0,
				expires: (value as { expires?: number }).expires,
			};
		}
		throw new TypeError(
			"keyv: value must be a string or a primitive envelope at the storage boundary",
		);
	}

	public async get<Value>(key: string): Promise<KeyvStorageGetResult<Value>> {
		try {
			assertWellFormed(key, "key");
			if (this._fastGet) {
				return KeyvBeat.wrapEnvelope<Value>(this._fastGet(key));
			}

			this.assertOpen();
			const prefixed = this.createKeyPrefix(key);
			if (this._remote) {
				return (await this._remote.get(prefixed)) as KeyvStorageGetResult<Value>;
			}

			return KeyvBeat.wrapEnvelope<Value>(
				this._native?.getEnvelope(this._handle as number, prefixed),
			);
		} catch (error) {
			return this.fail(error, undefined);
		}
	}

	public async getMany<Value>(
		keys: string[],
	): Promise<Array<KeyvStorageGetResult<Value | undefined>>> {
		if (!Array.isArray(keys)) {
			throw new TypeError("keyv: keys must be an array");
		}

		if (keys.length === 0) {
			return [];
		}

		try {
			this.assertOpen();
			for (const key of keys) {
				assertWellFormed(key, "key");
			}

			const prefixed = this._namespace ? keys.map((key) => this.createKeyPrefix(key)) : keys;
			if (this._remote) {
				return (await this._remote.getMany(prefixed)) as Array<
					KeyvStorageGetResult<Value | undefined>
				>;
			}

			const values = this._native?.getManyEnvelope(this._handle as number, prefixed) ?? [];
			for (let i = 0; i < values.length; i++) {
				values[i] = KeyvBeat.wrapEnvelope(values[i]) as
					| string
					| Buffer
					| { value: string | number | boolean | null; expires?: number }
					| undefined;
			}

			return values as Array<KeyvStorageGetResult<Value | undefined>>;
		} catch (error) {
			return this.fail(
				error,
				keys.map(() => undefined),
			);
		}
	}

	public async set(key: string, value: unknown, expires?: number): Promise<boolean> {
		try {
			assertWellFormed(key, "key");
			// Hot path: a string envelope, no expiry, embedded mode,
			// no namespace. One three-argument native call.
			if (
				this._fastSetString &&
				expires === undefined &&
				value !== null &&
				typeof value === "object" &&
				(value as { expires?: number }).expires === undefined &&
				typeof (value as { value: unknown }).value === "string" &&
				(value as { value: string }).value.isWellFormed()
			) {
				return this._fastSetString(key, (value as { value: string }).value);
			}

			this.assertOpen();

			const prefixed = this.createKeyPrefix(key);
			if (this._remote) {
				return await this._remote.set(prefixed, KeyvBeat.stringValue(value), expires);
			}

			const { text, kind, expires: envelopeExpires } = KeyvBeat.encodeValue(value);
			if (!this._native) {
				return false;
			}

			const nativeExpiry = nativeExpires(expires ?? envelopeExpires);
			return kind === 0
				? this._native.set(this._handle as number, prefixed, text, nativeExpiry)
				: this._native.setEnvelope(this._handle as number, prefixed, text, kind, nativeExpiry);
		} catch (error) {
			return this.fail(error, false);
		}
	}

	public async setMany<Value>(entries: KeyvStorageEntry<Value>[]): Promise<boolean[] | undefined> {
		if (!Array.isArray(entries)) {
			throw new TypeError("keyv: entries must be an array");
		}

		if (entries.length === 0) {
			return [];
		}

		try {
			this.assertOpen();
			if (this._remote) {
				const mapped = entries.map((entry) => {
					assertWellFormed(entry.key, "key");
					return {
						key: this.createKeyPrefix(entry.key),
						value: KeyvBeat.stringValue(entry.value),
						expires: entry.expires,
					};
				});
				return await this._remote.setMany(mapped);
			}

			if (!this._native) {
				return entries.map(() => false);
			}

			// An entry getter can call setMany again while this
			// batch fills its scratch. A reentrant batch gets
			// fresh arrays. It must not clear the outer batch.
			const reuseScratch = !this._batchBusy;
			if (reuseScratch) {
				this._batchBusy = true;
				if (this._batchKeys.length < entries.length) {
					this._batchKeys = new Array(entries.length);
					this._batchValues = new Array(entries.length);
					this._batchKinds = new Uint8Array(entries.length);
					this._batchExpires = new Float64Array(entries.length);
				}
			}

			const keys = reuseScratch ? this._batchKeys : new Array<string>(entries.length);
			const values = reuseScratch ? this._batchValues : new Array<string>(entries.length);
			keys.length = entries.length;
			values.length = entries.length;
			const kinds = reuseScratch ? this._batchKinds : new Uint8Array(entries.length);
			const expires = reuseScratch ? this._batchExpires : new Float64Array(entries.length);
			try {
				for (let i = 0; i < entries.length; i++) {
					const entry = entries[i];
					assertWellFormed(entry.key, "key");
					keys[i] = this._namespace ? this.createKeyPrefix(entry.key) : entry.key;
					const value = entry.value as { value?: unknown; expires?: number } | string;
					if (
						value !== null &&
						typeof value === "object" &&
						typeof value.value === "string" &&
						value.value.isWellFormed()
					) {
						values[i] = value.value;
						kinds[i] = 1;
						expires[i] = nativeExpires(entry.expires ?? value.expires);
					} else {
						const encoded = KeyvBeat.encodeValue(entry.value);
						values[i] = encoded.text;
						kinds[i] = encoded.kind;
						expires[i] = nativeExpires(entry.expires ?? encoded.expires);
					}
				}

				return this._native.setManyFlat(
					this._handle as number,
					keys,
					values,
					kinds.subarray(0, entries.length),
					expires.subarray(0, entries.length),
				);
			} finally {
				// Release the batch strings. Scratch capacity for a
				// very large batch does not stay for the adapter life.
				keys.length = 0;
				values.length = 0;
				if (reuseScratch) {
					this._batchBusy = false;
					if (entries.length > 8192) {
						this._batchKeys = [];
						this._batchValues = [];
						this._batchKinds = new Uint8Array(0);
						this._batchExpires = new Float64Array(0);
					}
				}
			}
		} catch (error) {
			return this.fail(
				error,
				entries.map(() => false),
			);
		}
	}

	public async delete(key: string): Promise<boolean> {
		try {
			assertWellFormed(key, "key");
			this.assertOpen();
			const prefixed = this.createKeyPrefix(key);
			return this._remote
				? await this._remote.delete(prefixed)
				: (this._native?.delete(this._handle as number, prefixed) ?? false);
		} catch (error) {
			return this.fail(error, false);
		}
	}

	public async deleteMany(keys: string[]): Promise<boolean[]> {
		if (!Array.isArray(keys)) {
			throw new TypeError("keyv: keys must be an array");
		}

		if (keys.length === 0) {
			return [];
		}

		try {
			this.assertOpen();
			for (const key of keys) {
				assertWellFormed(key, "key");
			}

			const prefixed = this._namespace ? keys.map((key) => this.createKeyPrefix(key)) : keys;
			return this._remote
				? await this._remote.deleteMany(prefixed)
				: (this._native?.deleteMany(this._handle as number, prefixed) ?? keys.map(() => false));
		} catch (error) {
			return this.fail(
				error,
				keys.map(() => false),
			);
		}
	}

	public async has(key: string): Promise<boolean> {
		try {
			assertWellFormed(key, "key");
			this.assertOpen();
			const prefixed = this.createKeyPrefix(key);
			return this._remote
				? await this._remote.has(prefixed)
				: (this._native?.has(this._handle as number, prefixed) ?? false);
		} catch (error) {
			return this.fail(error, false);
		}
	}

	public async hasMany(keys: string[]): Promise<boolean[]> {
		if (!Array.isArray(keys)) {
			throw new TypeError("keyv: keys must be an array");
		}

		if (keys.length === 0) {
			return [];
		}

		try {
			this.assertOpen();
			for (const key of keys) {
				assertWellFormed(key, "key");
			}

			const prefixed = this._namespace ? keys.map((key) => this.createKeyPrefix(key)) : keys;
			return this._remote
				? await this._remote.hasMany(prefixed)
				: (this._native?.hasMany(this._handle as number, prefixed) ?? keys.map(() => false));
		} catch (error) {
			return this.fail(
				error,
				keys.map(() => false),
			);
		}
	}

	public async clear(): Promise<void> {
		try {
			this.assertOpen();
			if (this._remote) {
				await this._remote.clear(this.scopePrefix(), (key) => this.inScope(key));
			} else {
				this._native?.clear(
					this._handle as number,
					this.scopePrefix(),
					this._namespaceSeparator,
					this._noNamespaceAffectsAll ? 1 : 0,
				);
			}
		} catch (error) {
			this.fail(error, undefined);
		}
	}

	public async clearExpired(): Promise<void> {
		try {
			this.assertOpen();
			// Remote expiry is native to the BEAT server.
			this._native?.clearExpired(this._handle as number);
		} catch (error) {
			this.fail(error, undefined);
		}
	}

	public async *iterator<Value>(): AsyncGenerator<
		Array<string | Awaited<Value> | undefined>,
		void,
		unknown
	> {
		// Embedded mode scans one shard at a time. Snapshot
		// memory stays near one shard, not the full store.
		if (!this._remote && this._native?.scanShardEnvelope) {
			for (let shard = 0; shard < this._shards; shard++) {
				let pairs: Array<[string, unknown]>;
				try {
					this.assertOpen();
					pairs = this._native.scanShardEnvelope(
						this._handle as number,
						this.scopePrefix(),
						this._namespaceSeparator,
						this._noNamespaceAffectsAll ? 1 : 0,
						shard,
					);
				} catch (error) {
					this.fail(error, undefined);
					return;
				}

				for (const [key, value] of pairs) {
					yield [this.getKeyWithoutPrefix(key), value as Awaited<Value>];
				}
			}

			return;
		}

		let pairs: Array<[string, unknown]>;
		try {
			this.assertOpen();
			pairs = this._remote
				? await this._remote.scan(this.scopePrefix(), (key) => this.inScope(key))
				: (this._native?.scanEnvelope(
						this._handle as number,
						this.scopePrefix(),
						this._namespaceSeparator,
						this._noNamespaceAffectsAll ? 1 : 0,
					) ?? []);
		} catch (error) {
			this.fail(error, undefined);
			return;
		}

		for (const [key, value] of pairs) {
			yield [this.getKeyWithoutPrefix(key), value as Awaited<Value>];
		}
	}

	/** The remote client, in remote mode. It connects on first use. */
	public async getClient(): Promise<BeatClientLike> {
		this.assertOpen();
		if (!this._remote) {
			throw new Error("keyv: embedded mode has no remote client");
		}

		return this._remote.getClient();
	}

	public async disconnect(): Promise<void> {
		if (this._closed) {
			return;
		}

		this._closed = true;
		this._fastGet = undefined;
		this._fastSetString = undefined;
		this.stopClearExpiredTimer();
		if (this._remote) {
			await this._remote.disconnect();
		}

		if (this._native && this._handle !== undefined) {
			this._native.destroy(this._handle);
			this._handle = undefined;
		}

		this._batchKeys = [];
		this._batchValues = [];
		this._batchKinds = new Uint8Array(0);
		this._batchExpires = new Float64Array(0);
		this.emit("disconnect");
	}

	private startClearExpiredTimer(): void {
		this.stopClearExpiredTimer();
		if (this._clearExpiredInterval > 0 && !this._closed) {
			const delay = Math.min(this._clearExpiredInterval, maxTimerDelay);
			this._clearExpiredTimer = setInterval(() => {
				void this.clearExpired().catch(() => {});
			}, delay);
			this._clearExpiredTimer.unref();
		}
	}

	private stopClearExpiredTimer(): void {
		if (this._clearExpiredTimer) {
			clearInterval(this._clearExpiredTimer);
			this._clearExpiredTimer = undefined;
		}
	}
}

/**
 * Create a Keyv instance with the BEAT storage adapter.
 * @param {string | BeatClientLike | KeyvBeatOptions} [connect] - Remote address, client, or options.
 * @param {KeyvBeatOptions} [options] - Adapter options.
 * @returns {Keyv} A Keyv instance.
 */
export const createKeyvBeat = (
	connect?: string | BeatClientLike | KeyvBeatOptions,
	options?: KeyvBeatOptions,
) => {
	const adapter = new KeyvBeat(connect, options);
	return new Keyv({ store: adapter, namespace: adapter.namespace });
};

export default KeyvBeat;
export type { BeatClientLike, KeyvBeatOptions, KeyvBeatStats } from "./types.js";
