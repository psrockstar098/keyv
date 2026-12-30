// Big-number benchmark: embedded @keyv/beat vs raw native vs JS Map.
// Both baselines run every shape: sequential, batch-256, burst, and
// changing-value writes. Run: bun benchmark/combined.ts (or pnpm benchmark)
import Keyv from "keyv";
import KeyvBeat from "../src/index.js";
import { loadNative } from "../src/native.js";

const OPS = Number(process.env.OPS ?? 200_000);
const KEYS = Number(process.env.KEYS ?? 100_000);
const VALUE = "x".repeat(Number(process.env.VALUE_BYTES ?? 256));
// Distinct values for the changing-write shape, so no write is a no-op.
const CHANGING = Array.from({ length: 1024 }, (_, i) =>
	`${i}`.padStart(8, "0") + "y".repeat(Math.max(0, VALUE.length - 8)),
);

function rssMb(): number {
	return process.memoryUsage().rss / 1024 / 1024;
}

type Result = { name: string; opsPerSec: number; rssDeltaMb: number; cpuMsPer100k: number };

async function bench(name: string, ops: number, run: () => Promise<void>): Promise<Result> {
	const rssBefore = rssMb();
	const cpuBefore = process.cpuUsage();
	const start = performance.now();
	await run();
	const seconds = (performance.now() - start) / 1000;
	const cpu = process.cpuUsage(cpuBefore);
	const cpuMs = (cpu.user + cpu.system) / 1000;
	const result = {
		name,
		opsPerSec: Math.round(ops / seconds),
		rssDeltaMb: Math.round((rssMb() - rssBefore) * 10) / 10,
		cpuMsPer100k: Math.round((cpuMs / ops) * 100_000),
	};
	console.log(result);
	return result;
}

const keys = Array.from({ length: KEYS }, (_, i) => `key-${i}`);
const batch = keys.slice(0, 256);

async function keyvShapes(label: string, keyv: Keyv): Promise<void> {
	for (const key of keys) {
		await keyv.set(key, VALUE);
	}

	await bench(`${label} get sequential`, OPS, async () => {
		for (let i = 0; i < OPS; i++) {
			await keyv.get(keys[i % KEYS]);
		}
	});
	await bench(`${label} set sequential same value`, OPS, async () => {
		for (let i = 0; i < OPS; i++) {
			await keyv.set(keys[i % KEYS], VALUE);
		}
	});
	await bench(`${label} set sequential changing value`, OPS, async () => {
		for (let i = 0; i < OPS; i++) {
			await keyv.set(keys[i % KEYS], CHANGING[i % CHANGING.length]);
		}
	});
	await bench(`${label} getMany batch-256`, OPS, async () => {
		for (let done = 0; done < OPS; done += 256) {
			await keyv.get(batch);
		}
	});
	const entries = batch.map((key) => ({ key, value: VALUE }));
	await bench(`${label} setMany batch-256`, OPS, async () => {
		for (let done = 0; done < OPS; done += 256) {
			await keyv.setMany(entries);
		}
	});
	for (const concurrency of [256, 2000]) {
		await bench(`${label} get burst-${concurrency}`, OPS, async () => {
			for (let done = 0; done < OPS; done += concurrency) {
				await Promise.all(
					Array.from({ length: concurrency }, (_, i) => keyv.get(keys[(done + i) % KEYS])),
				);
			}
		});
	}
}

async function main(): Promise<void> {
	console.log(
		`ops=${OPS} keys=${KEYS} valueBytes=${VALUE.length} runtime=${process.versions.bun ? `bun ${process.versions.bun}` : `node ${process.version}`}`,
	);

	// Baseline 1: raw native engine, no Keyv, no adapter.
	const native = loadNative();
	const handle = native.create(64, 0);
	for (const key of keys) {
		native.set(handle, key, VALUE, 0);
	}

	await bench("raw native get sequential", OPS, async () => {
		for (let i = 0; i < OPS; i++) {
			native.get(handle, keys[i % KEYS]);
		}
	});
	await bench("raw native set sequential changing value", OPS, async () => {
		for (let i = 0; i < OPS; i++) {
			native.set(handle, keys[i % KEYS], CHANGING[i % CHANGING.length], 0);
		}
	});
	await bench("raw native getMany batch-256", OPS, async () => {
		for (let done = 0; done < OPS; done += 256) {
			native.getMany(handle, batch);
		}
	});
	native.destroy(handle);

	// Baseline 2: JS Map through Keyv core (the in-memory default).
	const mapKeyv = new Keyv();
	await keyvShapes("keyv+Map", mapKeyv);
	console.log("keyv+Map rssMb", Math.round(rssMb()));
	await mapKeyv.disconnect();

	// The adapter direct, with no Keyv core.
	const direct = new KeyvBeat();
	for (const key of keys) {
		await direct.set(key, VALUE);
	}

	await bench("adapter direct get sequential", OPS, async () => {
		for (let i = 0; i < OPS; i++) {
			await direct.get(keys[i % KEYS]);
		}
	});
	await bench("adapter direct getMany batch-256", OPS, async () => {
		for (let done = 0; done < OPS; done += 256) {
			await direct.getMany(batch);
		}
	});
	await direct.disconnect();

	// The adapter through Keyv core: primitive values take the
	// envelope lane and skip JSON serialization in embedded mode.
	const adapter = new KeyvBeat();
	const keyv = new Keyv({ store: adapter });
	await keyvShapes("keyv+beat embedded", keyv);
	console.log("stats final", adapter.stats(), "rssMb", Math.round(rssMb()));
	await keyv.disconnect();
}

await main();
