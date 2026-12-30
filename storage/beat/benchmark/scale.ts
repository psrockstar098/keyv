// Isolated 1M-key scale: run once per store in a fresh process.
// Usage: tsx benchmark/scale.ts map|beat
import Keyv from "keyv";
import KeyvBeat from "../src/index.js";

const KEYS = Number(process.env.KEYS ?? 1_000_000);
const OPS = Number(process.env.OPS ?? 200_000);
const VALUE = "x".repeat(256);
const store = process.argv[2] ?? "beat";
const rss = () => Math.round(process.memoryUsage().rss / 1024 / 1024);
const heap = () => Math.round(process.memoryUsage().heapUsed / 1024 / 1024);

async function bench(name: string, ops: number, run: () => Promise<void>) {
	const cpu0 = process.cpuUsage();
	const start = performance.now();
	await run();
	const sec = (performance.now() - start) / 1000;
	const cpu = process.cpuUsage(cpu0);
	console.log({
		name,
		opsPerSec: Math.round(ops / sec),
		cpuMsPer100k: Math.round(((cpu.user + cpu.system) / 1000 / ops) * 100_000),
		rssMb: rss(),
		heapMb: heap(),
	});
}

const adapter = store === "beat" ? new KeyvBeat() : undefined;
const keyv = adapter ? new Keyv({ store: adapter }) : new Keyv();
console.log({ store, keys: KEYS, rssMb: rss(), heapMb: heap() });
await bench(`${store} load setMany-1000`, KEYS, async () => {
	for (let done = 0; done < KEYS; done += 1000) {
		await keyv.setMany(
			Array.from({ length: 1000 }, (_, i) => ({ key: `key-${done + i}`, value: VALUE })),
		);
	}
});
const keys = Array.from({ length: KEYS }, (_, i) => `key-${i}`);
await bench(`${store} get sequential`, OPS, async () => {
	for (let i = 0; i < OPS; i++) {
		await keyv.get(keys[(i * 7919) % KEYS]);
	}
});
await bench(`${store} set changing`, OPS, async () => {
	for (let i = 0; i < OPS; i++) {
		await keyv.set(keys[(i * 7919) % KEYS], `${i}`.padStart(8, "0") + VALUE.slice(8));
	}
});
const batch = keys.slice(0, 256);
await bench(`${store} getMany-256`, OPS, async () => {
	for (let done = 0; done < OPS; done += 256) {
		await keyv.get(batch);
	}
});
console.log({ store, finalRssMb: rss(), finalHeapMb: heap(), stats: adapter?.stats() });
await keyv.disconnect();
