import type { KeyvSerializationAdapter } from "./types/adapters.js";
import type { KeyvAny } from "./types/keyv.js";

type BufferLike = Uint8Array & {
	toString(encoding?: string): string;
};

type GlobalBuffer = {
	isBuffer(value: unknown): value is BufferLike;
	from(data: Uint8Array): BufferLike;
	from(data: string, encoding: "base64"): BufferLike;
};

function getGlobalBuffer(): GlobalBuffer | undefined {
	return (globalThis as { Buffer?: GlobalBuffer }).Buffer;
}

function bytesToBase64(bytes: Uint8Array): string {
	const buffer = getGlobalBuffer();
	if (buffer) {
		return buffer.from(bytes).toString("base64");
	}

	let binary = "";
	for (const byte of bytes) {
		binary += String.fromCharCode(byte);
	}

	return btoa(binary);
}

function base64ToBytes(value: string): Uint8Array {
	const buffer = getGlobalBuffer();
	if (buffer) {
		return buffer.from(value, "base64");
	}

	const binary = atob(value);
	const bytes = new Uint8Array(binary.length);
	for (let index = 0; index < binary.length; index++) {
		bytes[index] = binary.charCodeAt(index);
	}

	return bytes;
}

function isBinaryValue(value: unknown): value is Uint8Array {
	const buffer = getGlobalBuffer();
	if (buffer?.isBuffer(value)) {
		return true;
	}

	return value instanceof Uint8Array;
}

/**
 * Pre-process a value tree, converting Buffer and BigInt to tagged strings
 * before JSON.stringify can call toJSON() on them.
 */
function prepare(value: KeyvAny): KeyvAny {
	if (value === null || value === undefined) {
		return value;
	}

	if (isBinaryValue(value)) {
		return `:base64:${bytesToBase64(value)}`;
	}

	if (typeof value === "bigint") {
		return `:bigint:${value.toString()}`;
	}

	if (typeof value === "string") {
		return value.startsWith(":") ? `:${value}` : value;
	}

	if (Array.isArray(value)) {
		let changed = false;
		const result = value.map((item) => {
			const prepared = prepare(item);
			if (prepared !== item) {
				changed = true;
			}

			return prepared;
		});
		return changed ? result : value;
	}

	if (typeof value === "object") {
		// Call toJSON if present (e.g. Date), then continue processing
		if (typeof value.toJSON === "function") {
			return prepare(value.toJSON());
		}

		// No prototype, so an own `__proto__` key (as JSON.parse creates) is copied like any other
		// key instead of hitting the prototype setter and being dropped. When no value in the
		// tree needs a tag or an escape, the input is already JSON-safe: return it as-is and
		// let JSON.stringify drop undefined properties itself.
		let result: Record<string, KeyvAny> | undefined;
		for (const key of Object.keys(value)) {
			if (value[key] === undefined) {
				continue;
			}

			const prepared = prepare(value[key]);
			if (prepared !== value[key] && result === undefined) {
				result = Object.create(null);
				for (const prior of Object.keys(value)) {
					if (prior === key) {
						break;
					}

					if (value[prior] !== undefined && result !== undefined) {
						result[prior] = value[prior];
					}
				}
			}

			if (result !== undefined) {
				result[key] = prepared;
			}
		}

		return result ?? value;
	}

	return value;
}

function reviveString(value: string): unknown {
	if (value.startsWith(":bigint:")) {
		return BigInt(value.slice(8));
	}

	if (value.startsWith(":base64:")) {
		return base64ToBytes(value.slice(8));
	}

	return value.startsWith(":") ? value.slice(1) : value;
}

/**
 * Revive tagged strings in place. The walk uses an explicit
 * stack, so deep nesting cannot overflow the call stack.
 * One parse does the work. No second parse runs.
 */
function reviveInPlace(root: unknown): unknown {
	if (typeof root === "string") {
		return reviveString(root);
	}

	if (root === null || typeof root !== "object") {
		return root;
	}

	const stack: Array<Record<string, unknown> | unknown[]> = [
		root as Record<string, unknown> | unknown[],
	];
	while (stack.length > 0) {
		const node = stack.pop() as Record<string, unknown> | unknown[];
		if (Array.isArray(node)) {
			for (let index = 0; index < node.length; index++) {
				const value = node[index];
				if (typeof value === "string") {
					if (value.startsWith(":")) {
						node[index] = reviveString(value);
					}
				} else if (value !== null && typeof value === "object") {
					stack.push(value as Record<string, unknown> | unknown[]);
				}
			}
		} else {
			for (const key of Object.keys(node)) {
				const value = node[key];
				if (typeof value === "string") {
					if (value.startsWith(":")) {
						const revived = reviveString(value);
						if (key === "__proto__") {
							// A plain set hits the prototype setter.
							// Keep the own key that JSON.parse made.
							Object.defineProperty(node, key, {
								value: revived,
								writable: true,
								enumerable: true,
								configurable: true,
							});
						} else {
							node[key] = revived;
						}
					}
				} else if (value !== null && typeof value === "object") {
					stack.push(value as Record<string, unknown> | unknown[]);
				}
			}
		}
	}

	return root;
}

export class KeyvJsonSerializer implements KeyvSerializationAdapter {
	stringify(object: unknown): string {
		return JSON.stringify(prepare(object));
	}

	parse<T>(data: string): T {
		const parsed = JSON.parse(data) as T;
		// A colon string opens with a quote and a colon, after
		// a bracket, a comma, a colon, or the text start. An
		// escaped colon also counts. With neither form in the
		// text, no string can need the revive walk.
		if (!/(^|[[{\s,:])":/.test(data) && !data.includes("\\u003a") && !data.includes("\\u003A")) {
			return parsed;
		}

		return reviveInPlace(parsed) as T;
	}
}

export const jsonSerializer = new KeyvJsonSerializer();

export default KeyvJsonSerializer;
