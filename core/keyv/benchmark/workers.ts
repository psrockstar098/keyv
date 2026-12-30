// Worker concurrency: each worker owns an embedded engine (shard
// scale-out), plus a shared-handle correctness run where workers
// share one engine through its numeric handle.
// Usage: tsx benchmark/workers.ts
import { Worker } from "node:worker_threads";
import { loadNative } from "../src/adapters/beat/native.js";

const WORKERS = Number(process.env.WORKERS ?? 4);
const OPS_PER_WORKER = Number(process.env.OPS ?? 200_000);
const KEYS = 100_000;
const nativePath = new URL(`../prebuilds/${process.platform}-${process.arch}/beat.node`, import.meta.url).pathname;

const workerCode = `
const { parentPort, workerData } = require("node:worker_threads");
const native = require(workerData.nativePath);
const handle = workerData.handle ?? native.create(64, 0);
const value = "x".repeat(256);
for (let i = 0; i < workerData.keys; i++) native.set(handle, "key-" + i, value, 0);
const start = performance.now();
let hits = 0;
for (let i = 0; i < workerData.ops; i++) {
  const key = "key-" + ((i * 7919) % workerData.keys);
  if (i % 2 === 0) { if (native.get(handle, key)) hits++; }
  else native.set(handle, key, value, 0);
}
parentPort.postMessage({ ms: performance.now() - start, hits, stats: native.stats(handle) });
`;

async function run(label: string, sharedHandle?: number) {
	const start = performance.now();
	const results = await Promise.all(
		Array.from(
			{ length: WORKERS },
			() =>
				new Promise<{ ms: number; hits: number; stats: unknown }>((resolve, reject) => {
					const worker = new Worker(workerCode, {
						eval: true,
						workerData: { nativePath, handle: sharedHandle, keys: KEYS, ops: OPS_PER_WORKER },
					});
					worker.once("message", resolve);
					worker.once("error", reject);
				}),
		),
	);
	void start;
	// Parallel throughput: total ops over the slowest worker op phase.
	// Load time is outside the op phase each worker times itself.
	const sec = Math.max(...results.map((r) => r.ms)) / 1000;
	console.log({
		label,
		workers: WORKERS,
		totalOps: WORKERS * OPS_PER_WORKER,
		opsPerSec: Math.round((WORKERS * OPS_PER_WORKER) / sec),
		hits: results.reduce((a, r) => a + r.hits, 0),
	});
}

await run("workers own engine each");
const native = loadNative();
const handle = native.create(64, 0);
await run("workers shared handle", handle);
console.log("shared stats", native.stats(handle));
native.destroy(handle);
