// No static node: imports: browser bundles must load core and fall
// back to Map. Node builtins resolve lazily inside loadNative.
import type { KeyvBeatStats } from "./types.js";

/**
 * The embedded engine surface. Each method is one JS-to-native call.
 * Batch methods take the full batch in that one call.
 */
/** A primitive Keyv envelope stored without serialization. */
export type BeatEnvelope = {
	value: string | number | boolean | null;
	expires?: number;
};

/** Stored kind: 1 string, 2 number, 3 boolean, 4 null. */
export type BeatKind = 1 | 2 | 3 | 4;

export type BeatNative = {
	create: (shards: number, maxEntries: number) => number;
	destroy: (handle: number) => void;
	get: (handle: number, key: string) => string | undefined;
	getEnvelope: (handle: number, key: string) => string | Buffer | BeatEnvelope | undefined;
	set: (handle: number, key: string, value: string, expires: number) => boolean;
	setEnvelope: (
		handle: number,
		key: string,
		value: string,
		kind: BeatKind,
		expires: number,
	) => boolean;
	setString: (handle: number, key: string, value: string) => boolean;
	delete: (handle: number, key: string) => boolean;
	has: (handle: number, key: string) => boolean;
	getMany: (handle: number, keys: string[]) => Array<string | undefined>;
	getManyEnvelope: (
		handle: number,
		keys: string[],
	) => Array<string | Buffer | BeatEnvelope | undefined>;
	setMany: (handle: number, entries: Array<[string, string, number]>) => boolean[];
	setManyEnvelope: (
		handle: number,
		entries: Array<[string, string, BeatKind, number]>,
	) => boolean[];
	setManyFlat: (
		handle: number,
		keys: string[],
		values: string[],
		kinds: Uint8Array,
		expires: Float64Array,
	) => boolean[];
	deleteMany: (handle: number, keys: string[]) => boolean[];
	hasMany: (handle: number, keys: string[]) => boolean[];
	clear: (handle: number, prefix: string, separator: string, all: number) => void;
	scan: (handle: number, prefix: string, separator: string, all: number) => Array<[string, string]>;
	scanEnvelope: (
		handle: number,
		prefix: string,
		separator: string,
		all: number,
	) => Array<[string, string | BeatEnvelope]>;
	scanShardEnvelope?: (
		handle: number,
		prefix: string,
		separator: string,
		all: number,
		shard: number,
	) => Array<[string, string | BeatEnvelope]>;
	clearExpired: (handle: number) => void;
	stats: (handle: number) => KeyvBeatStats;
};

let cached: BeatNative | undefined;

/**
 * Load the prebuilt native engine for this platform.
 * Users do not install Zig. The package ships one prebuild per platform.
 * @param {string} [nativePath] - A custom path to a `.node` file.
 * @returns {BeatNative} The native engine functions.
 */
export function loadNative(nativePath?: string): BeatNative {
	if (cached && nativePath === undefined) {
		return cached;
	}

	const getBuiltin = (globalThis as { process?: { getBuiltinModule?: (id: string) => unknown } })
		.process?.getBuiltinModule;
	if (!getBuiltin) {
		throw new Error("keyv: embedded BEAT needs Node.js; falling back is the caller's job");
	}
	const { createRequire } = getBuiltin("node:module") as typeof import("node:module");
	const { dirname, join } = getBuiltin("node:path") as typeof import("node:path");
	const { fileURLToPath } = getBuiltin("node:url") as typeof import("node:url");
	const here = dirname(fileURLToPath(import.meta.url));
	const candidates = nativePath
		? [nativePath]
		: [
				// Installed layout: dist/ sits next to prebuilds/.
				join(here, "..", "prebuilds", `${process.platform}-${process.arch}`, "beat.node"),
				// Source layout: src/ sits next to prebuilds/.
				join(here, "..", "..", "prebuilds", `${process.platform}-${process.arch}`, "beat.node"),
				// Core source layout: src/adapters/beat/ sits under the package root.
				join(
					here,
					"..",
					"..",
					"..",
					"prebuilds",
					`${process.platform}-${process.arch}`,
					"beat.node",
				),
			];
	let lastError: unknown;
	for (const candidate of candidates) {
		try {
			const loaded = createRequire(import.meta.url)(candidate) as BeatNative;
			if (nativePath === undefined) {
				cached = loaded;
			}

			return loaded;
		} catch (error) {
			lastError = error;
		}
	}

	throw new Error(
		`keyv: no embedded engine for ${process.platform}-${process.arch}. ` +
			"Use remote mode with a BEAT server, or build the engine with `pnpm build:native`.",
		{ cause: lastError },
	);
}
