import { describe, expect, test } from "vitest";
import Keyv, { KeyvBeat, KeyvMemoryAdapter } from "../src/index.js";

describe("default store", () => {
	test("npm i keyv alone runs embedded BEAT", async () => {
		const keyv = new Keyv();
		expect(keyv.store).toBeInstanceOf(KeyvBeat);
		await keyv.set("a", "hello");
		expect(await keyv.get("a")).toBe("hello");
		await keyv.disconnect();
	});

	test("beat:false forces Map fallback", async () => {
		const keyv = new Keyv({ beat: false });
		expect(keyv.store).toBeInstanceOf(KeyvMemoryAdapter);
		await keyv.set("a", 1);
		expect(await keyv.get("a")).toBe(1);
	});
});
