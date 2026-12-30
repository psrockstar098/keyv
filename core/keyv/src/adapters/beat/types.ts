/**
 * A connected BEAT client with the shape of the `beat-js` SDK client.
 * Supply one directly, or let the adapter load `beat-js` for remote mode.
 */
export type BeatClientLike = {
	get: (key: string) => Promise<string | null>;
	set: (key: string, value: string, options?: unknown) => Promise<unknown>;
	setEx: (key: string, ttlMs: number, value: string, options?: unknown) => Promise<unknown>;
	del: (key: string) => Promise<number>;
	mGet: (keys: string[]) => Promise<Array<string | null>>;
	mSet: (entries: Array<[string, string]>, options?: unknown) => Promise<unknown>;
	ttl: (key: string) => Promise<number>;
	batch: (ops: unknown[]) => Promise<Array<{ ok: boolean; value?: unknown; error?: Error }>>;
	scanPage: (
		prefix: string,
		cursor: bigint,
		limit: number,
	) => Promise<{ items: string[]; nextCursor: bigint }>;
	close: () => Promise<void>;
	closed?: boolean;
	reconnect?: () => Promise<BeatClientLike>;
};

/** Statistics from the embedded engine. */
export type KeyvBeatStats = {
	entries: number;
	bytes: number;
	hits: number;
	misses: number;
	evictions: number;
	shards: number;
	/** Table and slab bytes that the engine retains. */
	retainedBytes: number;
};

/**
 * Constructor options for `KeyvBeat`.
 */
export type KeyvBeatOptions = {
	/**
	 * Run the embedded Zig engine in this process. This is the default
	 * when no remote address or client is given.
	 * @default true
	 */
	embedded?: boolean;
	/**
	 * Remote BEAT server address, for example `beat://127.0.0.1:5555`.
	 * Set this, or pass it as the first constructor argument, to use
	 * remote mode instead of the embedded engine.
	 */
	uri?: string;
	/** Remote BEAT host. @default '127.0.0.1' */
	host?: string;
	/** Remote BEAT port. @default 5555 */
	port?: number;
	/** A connected BEAT client. The adapter uses it in remote mode. */
	client?: BeatClientLike;
	/**
	 * A factory that returns a connected BEAT client.
	 * Use it to control remote connection options.
	 */
	createClient?: () => Promise<BeatClientLike>;
	/** Extra options to pass to the `beat-js` connect function. */
	connectOptions?: Record<string, unknown>;
	/** Namespace prefix for keys. Keyv core sets this value. */
	namespace?: string;
	/** Separator between the namespace and the key. @default '::' */
	namespaceSeparator?: string;
	/**
	 * With no namespace, `clear()` and `iterator()` touch every key.
	 * The default touches only keys with no separator.
	 * @default false
	 */
	noNamespaceAffectsAll?: boolean;
	/**
	 * Throw on errors. With `false`, the adapter emits `error` and
	 * returns the empty result for the operation.
	 * @default true
	 */
	throwOnErrors?: boolean;
	/** Embedded engine shard count, from 1 to 1024. @default 64 */
	shards?: number;
	/**
	 * Maximum entries in the embedded engine. `0` means no limit.
	 * At the limit, the engine evicts with a clock hand.
	 * @default 0
	 */
	maxEntries?: number;
	/** Keys per remote batch chunk, from 1 to 10000. @default 1000 */
	batchSize?: number;
	/** Keys per remote scan page, from 1 to 10000. @default 1000 */
	clearBatchSize?: number;
	/** Remote write durability level, from 0 to 3. */
	durability?: number;
	/**
	 * Interval in milliseconds for the removal of expired entries.
	 * `0` turns the timer off. Expiry also applies on each read.
	 * @default 0
	 */
	clearExpiredInterval?: number;
	/** Path to a custom native `.node` file for embedded mode. */
	nativePath?: string;
};
