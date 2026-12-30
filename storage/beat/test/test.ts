import { keyvIteratorTests, keyvTestSuite, storageTestSuite } from "@keyv/test-suite";
import Keyv from "keyv";
import { describe, expect, test } from "vitest";
import KeyvBeat, { type BeatClientLike, createKeyv } from "../src/index.js";

const store = () => new KeyvBeat();

keyvTestSuite(test, Keyv, store);
keyvIteratorTests(test, Keyv, store);
storageTestSuite(test, store);

describe("embedded engine", () => {
	test("is the default mode and reports stats", async () => {
		const adapter = new KeyvBeat({ maxEntries: 100 });
		expect(adapter.embedded).toBe(true);
		await adapter.set("a", "1");
		await adapter.get("a");
		await adapter.get("missing");
		const stats = adapter.stats();
		expect(stats?.entries).toBe(1);
		expect(stats?.hits).toBe(1);
		expect(stats?.misses).toBe(1);
		expect(stats?.shards).toBe(64);
		await adapter.disconnect();
	});

	test("maxEntries bounds growth with eviction", async () => {
		const adapter = new KeyvBeat({ maxEntries: 10 });
		for (let i = 0; i < 100; i++) {
			await adapter.set(`key-${i}`, `value-${i}`);
		}

		expect(adapter.stats()?.entries).toBe(10);
		expect(adapter.stats()?.evictions).toBe(90);
		await adapter.disconnect();
	});

	test("batch methods keep input order with duplicates", async () => {
		const adapter = new KeyvBeat();
		await adapter.setMany([
			{ key: "a", value: "1" },
			{ key: "b", value: "2" },
		]);
		expect(await adapter.getMany(["b", "missing", "a", "b"])).toEqual(["2", undefined, "1", "2"]);
		expect(await adapter.hasMany(["a", "missing"])).toEqual([true, false]);
		expect(await adapter.deleteMany(["a", "missing", "a"])).toEqual([true, false, false]);
		await adapter.disconnect();
	});

	test("rejects operations after disconnect", async () => {
		const adapter = new KeyvBeat();
		await adapter.set("a", "1");
		await adapter.disconnect();
		await expect(adapter.get("a")).rejects.toThrow();
	});

	test("createKeyv returns a Keyv instance", async () => {
		const keyv = createKeyv();
		expect(keyv).toBeInstanceOf(Keyv);
		await keyv.set("a", { nested: true });
		expect(await keyv.get("a")).toEqual({ nested: true });
		await keyv.disconnect();
	});
});

describe("envelope lane", () => {
	test("primitive values round-trip through Keyv without serialization", async () => {
		const keyv = new Keyv({ store: new KeyvBeat() });
		await keyv.set("string", "hello");
		await keyv.set("colon", ":bigint:123");
		await keyv.set("number", 42.5);
		await keyv.set("boolean", true);
		await keyv.set("null", null);
		await keyv.set("object", { nested: [1, ":x"] });
		expect(await keyv.get("string")).toBe("hello");
		expect(await keyv.get("colon")).toBe(":bigint:123");
		expect(await keyv.get("number")).toBe(42.5);
		expect(await keyv.get("boolean")).toBe(true);
		expect(await keyv.get("null")).toBeNull();
		expect(await keyv.get("object")).toEqual({ nested: [1, ":x"] });
		expect(await keyv.getMany(["string", "number", "missing"])).toEqual(["hello", 42.5, undefined]);
		await keyv.setMany([
			{ key: "many-string", value: "a" },
			{ key: "many-number", value: 7 },
		]);
		expect(await keyv.getMany(["many-string", "many-number"])).toEqual(["a", 7]);
		await keyv.disconnect();
	});

	test("direct string storage keeps the string contract", async () => {
		const adapter = new KeyvBeat();
		expect(adapter.capabilities.envelope).toBe(true);
		await adapter.set("plain", "hello");
		expect(await adapter.get("plain")).toBe("hello");
		await adapter.set("json", '{"value":1}');
		expect(await adapter.get("json")).toBe('{"value":1}');
		await adapter.disconnect();
	});

	test("custom serialization still works", async () => {
		const keyv = new Keyv({
			store: new KeyvBeat(),
			serialization: {
				stringify: (object: unknown) => JSON.stringify(object),
				parse: <T>(data: string) => JSON.parse(data) as T,
			},
		});
		await keyv.set("custom", "value");
		expect(await keyv.get("custom")).toBe("value");
		await keyv.disconnect();
	});
});

describe("remote mode", () => {
	test("uses a supplied client with batch frames", async () => {
		const data = new Map<string, string>();
		const calls: string[] = [];
		const client: BeatClientLike = {
			async get(key) {
				calls.push("get");
				return data.get(key) ?? null;
			},
			async set(key, value) {
				data.set(key, value);
			},
			async setEx(key, _ttlMs, value) {
				data.set(key, value);
			},
			async del(key) {
				return data.delete(key) ? 1 : 0;
			},
			async mGet(keys) {
				calls.push("mGet");
				return keys.map((key) => data.get(key) ?? null);
			},
			async mSet(entries) {
				calls.push("mSet");
				for (const [key, value] of entries) {
					data.set(key, value);
				}
			},
			async ttl(key) {
				return data.has(key) ? -1 : -2;
			},
			async batch(ops) {
				calls.push("batch");
				return (ops as Array<{ name: string; key: string }>).map((op) => ({
					ok: true,
					value: op.name === "ttl" ? (data.has(op.key) ? -1 : -2) : data.delete(op.key) ? 1 : 0,
				}));
			},
			async scanPage(prefix) {
				return {
					items: [...data.keys()].filter((key) => key.startsWith(prefix)),
					nextCursor: 0n,
				};
			},
			async close() {},
		};
		const adapter = new KeyvBeat(client, { namespace: "ns" });
		expect(adapter.embedded).toBe(false);
		await adapter.setMany([
			{ key: "a", value: "1" },
			{ key: "b", value: "2" },
		]);
		expect(await adapter.getMany(["a", "b"])).toEqual(["1", "2"]);
		expect(calls).toContain("mSet");
		expect(calls).toContain("mGet");
		await adapter.clear();
		expect(await adapter.get("a")).toBeUndefined();
		await adapter.disconnect();
	});
});

describe("audit regressions", () => {
	test("large multibyte values round-trip exact", async () => {
		const keyv = new Keyv({ store: new KeyvBeat() });
		const value = "é".repeat(3000) + "😀".repeat(2000);
		await keyv.set("big", value);
		expect(await keyv.get("big")).toBe(value);
		await keyv.setMany([{ key: "big-many", value }]);
		expect(await keyv.get("big-many")).toBe(value);
		await keyv.disconnect();
	});

	test("lone surrogate values round-trip through Keyv exact", async () => {
		const keyv = new Keyv({ store: new KeyvBeat() });
		await keyv.set("lone", "\ud800x");
		expect(await keyv.get("lone")).toBe("\ud800x");
		await keyv.setMany([{ key: "lone-many", value: "\udc00" }]);
		expect(await keyv.get("lone-many")).toBe("\udc00");
		await keyv.disconnect();

		const adapter = new KeyvBeat();
		await expect(adapter.set("lone", { value: "\ud800" })).rejects.toThrow();
		await expect(adapter.set("\ud800", "1")).rejects.toThrow();
		await adapter.disconnect();
	});

	test("expires at the epoch deletes, envelope expires applies", async () => {
		const adapter = new KeyvBeat();
		await adapter.set("a", "1");
		await adapter.set("a", "2", 0);
		expect(await adapter.get("a")).toBeUndefined();
		await adapter.set("b", { value: "x", expires: Date.now() - 1000 });
		expect(await adapter.get("b")).toBeUndefined();
		await adapter.set("c", "3", Number.NaN);
		expect(await adapter.get("c")).toBe("3");
		await adapter.setMany([{ key: "d", value: "4", expires: 0 }]);
		expect(await adapter.get("d")).toBeUndefined();
		await adapter.disconnect();
	});

	test("negative zero keeps its sign in the envelope lane", async () => {
		const adapter = new KeyvBeat();
		await adapter.set("zero", { value: -0 });
		const raw = (await adapter.get("zero")) as { value: number };
		expect(Object.is(raw.value, -0)).toBe(true);
		await adapter.disconnect();
	});

	test("throwOnErrors false covers clearExpired and iterator", async () => {
		const adapter = new KeyvBeat({ throwOnErrors: false });
		await adapter.set("a", "1");
		await adapter.disconnect();
		await expect(adapter.clearExpired()).resolves.toBeUndefined();
		const seen: unknown[] = [];
		for await (const pair of adapter.iterator()) {
			seen.push(pair);
		}

		expect(seen).toEqual([]);
	});

	test("tiny entry churn does not grow retained slab bytes", async () => {
		const adapter = new KeyvBeat();
		await adapter.set("keep", "v");
		for (let i = 0; i < 50_000; i++) {
			await adapter.set(`k${i}`, "v");
			await adapter.delete(`k${i}`);
		}

		expect(await adapter.get("keep")).toBe("v");
		expect(adapter.stats()?.entries).toBe(1);
		// One slab chunk plus shard tables. Dead tiny entries
		// must join the free list, not pile up in new chunks.
		expect(adapter.stats()?.retainedBytes).toBeLessThan(256 * 1024);
		await adapter.disconnect();
	});

	test("a reentrant setMany does not clobber the outer batch", async () => {
		const adapter = new KeyvBeat();
		let reentered = false;
		const entries: Array<{ key: string; value: unknown }> = [
			{ key: "outer-1", value: { value: "one" } },
			{
				key: "outer-2",
				get value() {
					if (!reentered) {
						reentered = true;
						void adapter.setMany([{ key: "inner", value: { value: "in" } }]);
					}

					return { value: "two" };
				},
			},
			{ key: "outer-3", value: { value: "three" } },
		];
		const results = await adapter.setMany(entries);
		expect(results).toEqual([true, true, true]);
		expect(await adapter.getMany(["outer-1", "outer-2", "outer-3", "inner"])).toEqual([
			{ value: "one" },
			{ value: "two" },
			{ value: "three" },
			{ value: "in" },
		]);
		await adapter.disconnect();
	});

	test("bad adapter input fails at the boundary", async () => {
		const adapter = new KeyvBeat();
		await expect(adapter.getMany("a" as never)).rejects.toThrow();
		await expect(adapter.setMany("a" as never)).rejects.toThrow();
		expect(() => {
			adapter.namespaceSeparator = "";
		}).toThrow();
		expect(() => new KeyvBeat({ get: async () => null } as never)).toThrow();
		await adapter.disconnect();
	});

	test("IPv6 addresses parse and bad ports fail", async () => {
		const client = {
			async get() {
				return null;
			},
			async set() {},
			async setEx() {},
			async del() {
				return 0;
			},
			async mGet(keys: string[]) {
				return keys.map(() => null);
			},
			async mSet() {},
			async ttl() {
				return -2;
			},
			async batch() {
				return [];
			},
			async scanPage() {
				return { items: [], nextCursor: 0n };
			},
			async close() {},
		} satisfies BeatClientLike;
		const adapter = new KeyvBeat("beat://[::1]:5555", { client });
		expect(adapter.embedded).toBe(false);
		await adapter.disconnect();
		expect(() => new KeyvBeat("beat://127.0.0.1:99999", { client })).toThrow();
		expect(() => new KeyvBeat("beat://[::1", { client })).toThrow();
	});
});

describe("remote audit regressions", () => {
	const mockClient = (data: Map<string, string>): BeatClientLike => ({
		async get(key) {
			return data.get(key) ?? null;
		},
		async set(key, value) {
			data.set(key, value);
		},
		async setEx(key, _ttlMs, value) {
			data.set(key, value);
		},
		async del(key) {
			return data.delete(key) ? 1 : 0;
		},
		async mGet(keys) {
			return keys.map((key) => data.get(key) ?? null);
		},
		async mSet(entries) {
			for (const [key, value] of entries) {
				data.set(key, value);
			}
		},
		async ttl(key) {
			return data.has(key) ? -1 : -2;
		},
		async batch(ops) {
			return (ops as Array<{ name: string; key: string; value?: string; ttlMs?: number }>).map(
				(op) => {
					if (op.name === "del") {
						return { ok: true, value: data.delete(op.key) ? 1 : 0 };
					}

					data.set(op.key, op.value as string);
					return { ok: true, value: 1 };
				},
			);
		},
		async scanPage(prefix) {
			return {
				items: [...data.keys()].filter((key) => key.startsWith(prefix)),
				nextCursor: 0n,
			};
		},
		async close() {},
	});

	test("setMany keeps order when an entry is expired", async () => {
		const data = new Map<string, string>();
		const adapter = new KeyvBeat(mockClient(data));
		const past = Date.now() - 1000;
		await adapter.setMany([
			{ key: "a", value: "live" },
			{ key: "a", value: "gone", expires: past },
		]);
		expect(await adapter.get("a")).toBeUndefined();
		await adapter.setMany([
			{ key: "b", value: "gone", expires: past },
			{ key: "b", value: "live" },
		]);
		expect(await adapter.get("b")).toBe("live");
		await adapter.disconnect();
	});

	test("iterator skips keys that expire between scan and read", async () => {
		const data = new Map<string, string>([["live", "1"]]);
		const client = mockClient(data);
		const scanPage = client.scanPage.bind(client);
		client.scanPage = async (prefix, cursor, limit) => {
			const page = await scanPage(prefix, cursor, limit);
			return { items: [...page.items, "gone"], nextCursor: page.nextCursor };
		};
		const adapter = new KeyvBeat(client);
		const seen: unknown[] = [];
		for await (const pair of adapter.iterator()) {
			seen.push(pair);
		}

		expect(seen).toEqual([["live", "1"]]);
		await adapter.disconnect();
	});

	test("disconnect during connect closes the new client", async () => {
		const data = new Map<string, string>();
		let closed = false;
		let release: (() => void) | undefined;
		const adapter = new KeyvBeat({
			embedded: false,
			createClient: async () => {
				await new Promise<void>((resolve) => {
					release = resolve;
				});
				const client = mockClient(data);
				client.close = async () => {
					closed = true;
				};
				return client;
			},
		});
		const pending = adapter.get("a");
		const rejection = expect(pending).rejects.toThrow();
		const disconnecting = adapter.disconnect();
		release?.();
		await disconnecting;
		await rejection;
		expect(closed).toBe(true);
		await expect(adapter.getClient()).rejects.toThrow();
	});
});
