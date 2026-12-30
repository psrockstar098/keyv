import type { BeatClientLike } from "./types.js";

/** BEAT caps `ttl_ms` at 2^31-1, about 24.8 days. */
export const MAX_TTL_MS = 2_147_483_647;

/** Keep one remote frame below the BEAT frame limit. */
const MAX_FRAME_BYTES = 8 * 1024 * 1024;

type Write =
	| { name: "set"; key: string; value: string }
	| { name: "setex"; key: string; ttlMs: number; value: string };

/**
 * Remote operations on a BEAT server through a `beat-js` client.
 * Batch methods use one gather or batch frame per chunk.
 */
export class BeatRemote {
	private _client: BeatClientLike | undefined;
	private _clientPromise: Promise<BeatClientLike> | undefined;
	private _closed = false;
	private readonly _connect: (() => Promise<BeatClientLike>) | undefined;
	private readonly _batchSize: number;
	private readonly _clearBatchSize: number;
	private readonly _durability: number | undefined;

	constructor(options: {
		client?: BeatClientLike;
		connect?: () => Promise<BeatClientLike>;
		batchSize: number;
		clearBatchSize: number;
		durability?: number;
	}) {
		this._client = options.client;
		this._connect = options.connect;
		this._batchSize = options.batchSize;
		this._clearBatchSize = options.clearBatchSize;
		this._durability = options.durability;
	}

	async getClient(): Promise<BeatClientLike> {
		if (this._closed) {
			throw new Error("@keyv/beat: adapter is disconnected");
		}

		if (this._client && !this._client.closed) {
			return this._client;
		}

		this._clientPromise ??= this.connect().catch((error: unknown) => {
			this._clientPromise = undefined;
			throw error;
		});
		return this._clientPromise;
	}

	private async connect(): Promise<BeatClientLike> {
		let client: BeatClientLike;
		if (this._client?.closed && this._client.reconnect) {
			client = await this._client.reconnect();
		} else if (this._connect) {
			client = await this._connect();
		} else {
			throw new Error("@keyv/beat: the supplied client is closed and cannot reconnect");
		}

		if (this._closed) {
			// Disconnect ran during the connect. Do not leak
			// the new client or hand it to a closed adapter.
			await client.close().catch(() => {});
			throw new Error("@keyv/beat: adapter is disconnected");
		}

		this._client = client;
		this._clientPromise = undefined;
		return client;
	}

	async disconnect(): Promise<void> {
		this._closed = true;
		const pending = this._clientPromise;
		this._clientPromise = undefined;
		if (pending) {
			// The connect path closes its client on a closed
			// adapter. Wait for it, so no client leaks.
			await pending.catch(() => {});
		}

		const client = this._client;
		this._client = undefined;
		if (client && !client.closed) {
			await client.close().catch(() => {});
		}
	}

	private writeOptions(): { durability: number } | undefined {
		return this._durability === undefined ? undefined : { durability: this._durability };
	}

	private chunks<T>(items: T[], sizeOf?: (item: T) => number): T[][] {
		const out: T[][] = [];
		let chunk: T[] = [];
		let bytes = 0;
		for (const item of items) {
			const size = sizeOf ? sizeOf(item) : 0;
			if (chunk.length > 0 && (chunk.length >= this._batchSize || bytes + size > MAX_FRAME_BYTES)) {
				out.push(chunk);
				chunk = [];
				bytes = 0;
			}

			chunk.push(item);
			bytes += size;
		}

		if (chunk.length > 0) {
			out.push(chunk);
		}

		return out;
	}

	async get(key: string): Promise<string | undefined> {
		const client = await this.getClient();
		const value = await client.get(key);
		return value === null ? undefined : value;
	}

	async getMany(keys: string[]): Promise<Array<string | undefined>> {
		const client = await this.getClient();
		const results: Array<string | undefined> = [];
		for (const chunk of this.chunks(keys, (key) => Buffer.byteLength(key))) {
			const values = await client.mGet(chunk);
			if (!Array.isArray(values) || values.length !== chunk.length) {
				throw new Error("@keyv/beat: remote mGet result count does not match the keys");
			}

			for (const value of values) {
				results.push(value === null ? undefined : value);
			}
		}

		return results;
	}

	private writeFor(key: string, value: string, expires?: number): Write | undefined {
		if (typeof expires !== "number" || !Number.isFinite(expires)) {
			return { name: "set", key, value };
		}

		const ttlMs = expires - Date.now();
		if (ttlMs <= 0) {
			return undefined;
		}

		if (ttlMs > MAX_TTL_MS) {
			// Store with no native expiry. Keyv core still hides the
			// value after the deadline through its envelope check.
			return { name: "set", key, value };
		}

		return { name: "setex", key, ttlMs: Math.max(1, Math.ceil(ttlMs)), value };
	}

	async set(key: string, value: string, expires?: number): Promise<boolean> {
		const client = await this.getClient();
		const write = this.writeFor(key, value, expires);
		if (write === undefined) {
			await client.del(key);
			return true;
		}

		if (write.name === "setex") {
			await client.setEx(write.key, write.ttlMs, write.value, this.writeOptions());
		} else {
			await client.set(write.key, write.value, this.writeOptions());
		}

		return true;
	}

	async setMany(
		entries: Array<{ key: string; value: string; expires?: number }>,
	): Promise<boolean[]> {
		const client = await this.getClient();
		const results = new Array<boolean>(entries.length).fill(false);
		const writes = entries.map((entry) => this.writeFor(entry.key, entry.value, entry.expires));
		const sizeOf = (write: Write | undefined, index: number) =>
			Buffer.byteLength(entries[index].key) + (write ? Buffer.byteLength(write.value) : 0);
		const options = this.writeOptions();

		// A plain set for each entry takes one mSet frame per chunk.
		if (writes.every((write) => write?.name === "set")) {
			const live = writes as Array<Extract<Write, { name: "set" }>>;
			const indexed = live.map((write, index) => ({ write, index }));
			for (const chunk of this.chunks(indexed, ({ write, index }) => sizeOf(write, index))) {
				await client.mSet(
					chunk.map(({ write }) => [write.key, write.value] as [string, string]),
					options,
				);
				for (const { index } of chunk) {
					results[index] = true;
				}
			}

			return results;
		}

		// Mixed writes keep the entry order in one batch stream.
		// An expired entry deletes its key at its own position,
		// so a later write for the same key still wins, and an
		// expired last write still deletes.
		const indexed = writes.map((write, index) => ({ write, index }));
		for (const chunk of this.chunks(indexed, ({ write, index }) => sizeOf(write, index))) {
			const ops = chunk.map(({ write, index }) => {
				if (write === undefined) {
					return { name: "del", key: entries[index].key };
				}

				return options ? { ...write, opts: options } : write;
			});
			const batchResults = await client.batch(ops);
			if (!Array.isArray(batchResults) || batchResults.length !== chunk.length) {
				throw new Error("@keyv/beat: remote batch result count does not match the entries");
			}

			batchResults.forEach((result, position) => {
				if (!result.ok) {
					throw result.error ?? new Error("@keyv/beat: remote batch failed");
				}

				results[chunk[position].index] = true;
			});
		}

		return results;
	}

	async has(key: string): Promise<boolean> {
		const client = await this.getClient();
		return (await client.ttl(key)) !== -2;
	}

	private async batchValues<T>(
		ops: Array<{ name: string; key: string }>,
		map: (value: unknown) => T,
	): Promise<T[]> {
		const client = await this.getClient();
		const results: T[] = [];
		for (const chunk of this.chunks(ops, (op) => Buffer.byteLength(op.key))) {
			const batchResults = await client.batch(chunk);
			if (!Array.isArray(batchResults) || batchResults.length !== chunk.length) {
				throw new Error("@keyv/beat: remote batch result count does not match the keys");
			}

			for (const result of batchResults) {
				if (!result.ok) {
					throw result.error ?? new Error("@keyv/beat: remote batch failed");
				}

				results.push(map(result.value));
			}
		}

		return results;
	}

	async hasMany(keys: string[]): Promise<boolean[]> {
		return this.batchValues(
			keys.map((key) => ({ name: "ttl", key })),
			(value) => value !== -2,
		);
	}

	async delete(key: string): Promise<boolean> {
		const client = await this.getClient();
		return (await client.del(key)) > 0;
	}

	async deleteMany(keys: string[]): Promise<boolean[]> {
		return this.batchValues(
			keys.map((key) => ({ name: "del", key })),
			(value) => Number(value) > 0,
		);
	}

	async scanKeys(prefix: string, inScope: (key: string) => boolean): Promise<string[]> {
		const client = await this.getClient();
		const keys: string[] = [];
		let cursor = 0n;
		const seen = new Set<bigint>([0n]);
		for (;;) {
			const page = await client.scanPage(prefix, cursor, this._clearBatchSize);
			if (!page || !Array.isArray(page.items)) {
				throw new Error("@keyv/beat: remote scan page is not valid");
			}

			for (const key of page.items) {
				if (typeof key !== "string") {
					throw new Error("@keyv/beat: remote scan key is not a string");
				}

				if (inScope(key)) {
					keys.push(key);
				}
			}

			// A client can give the cursor as a number. Compare
			// in one type, or the end check never matches.
			let nextCursor: bigint;
			try {
				nextCursor = BigInt(page.nextCursor);
			} catch {
				throw new Error("@keyv/beat: remote scan cursor is not valid");
			}

			if (nextCursor === 0n) {
				return keys;
			}

			if (nextCursor < 0n || seen.has(nextCursor)) {
				throw new Error("@keyv/beat: scan cursor did not move");
			}

			seen.add(nextCursor);
			cursor = nextCursor;
		}
	}

	async clear(prefix: string, inScope: (key: string) => boolean): Promise<void> {
		const client = await this.getClient();
		const keys = await this.scanKeys(prefix, inScope);
		const ops = keys.map((key) => ({ name: "del", key }));
		for (const chunk of this.chunks(ops, (op) => Buffer.byteLength(op.key))) {
			const batchResults = await client.batch(chunk);
			if (!Array.isArray(batchResults) || batchResults.length !== chunk.length) {
				throw new Error("@keyv/beat: remote batch result count does not match the keys");
			}

			for (const result of batchResults) {
				if (!result.ok) {
					throw result.error ?? new Error("@keyv/beat: remote batch failed");
				}
			}
		}
	}

	async scan(prefix: string, inScope: (key: string) => boolean): Promise<Array<[string, string]>> {
		const keys = await this.scanKeys(prefix, inScope);
		const values = await this.getMany(keys);
		// A key can expire between the scan and the read.
		// Do not yield a pair with an undefined value.
		const pairs: Array<[string, string]> = [];
		for (let index = 0; index < keys.length; index++) {
			const value = values[index];
			if (value !== undefined) {
				pairs.push([keys[index], value]);
			}
		}

		return pairs;
	}
}
