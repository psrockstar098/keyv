// Build the embedded engine prebuild for one target with Zig.
// Users never run this script. CI runs it once per platform and
// the package ships each result under prebuilds/<platform>-<arch>/.
//
// Usage: node scripts/build-native.mjs [zig-target] [platform-arch]
// Example: node scripts/build-native.mjs x86_64-linux-gnu linux-x64
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, "..");
const target = process.argv[2];
const platformArch = process.argv[3] ?? `${process.platform}-${process.arch}`;
const outDir = join(root, "prebuilds", platformArch);
mkdirSync(outDir, { recursive: true });
const out = join(outDir, "beat.node");
const zig = process.env.ZIG ?? "zig";
const source = join(root, "native", "beat_kv.zig");
const targetArgs = target ? ["-target", target] : [];
// Ship baseline code. Native code from a build host can use instructions
// that a user CPU does not have and can stop the process with SIGILL.
const cpuArgs = ["-mcpu=baseline"];

// Node-API symbols come from the host process at load time.
// Linux resolves them with no link help. macOS needs dynamic
// lookup. Windows needs an import library for node.exe.
const napiSymbols = [
	"napi_create_array_with_length",
	"napi_create_buffer_copy",
	"napi_create_double",
	"napi_create_function",
	"napi_create_object",
	"napi_create_string_utf8",
	"napi_get_array_length",
	"napi_get_boolean",
	"napi_get_buffer_info",
	"napi_get_cb_info",
	"napi_get_element",
	"napi_get_null",
	"napi_get_undefined",
	"napi_get_value_double",
	"napi_get_value_string_utf8",
	"napi_get_typedarray_info",
	"napi_is_buffer",
	"napi_set_element",
	"napi_set_named_property",
	"napi_throw_error",
];

if (platformArch.startsWith("darwin-")) {
	const work = mkdtempSync(join(tmpdir(), "keyv-beat-"));
	const object = join(work, "beat_kv.o");
	execFileSync(
		zig,
		["build-obj", source, "-fPIC", "-O", "ReleaseFast", "-lc", ...targetArgs, ...cpuArgs, `-femit-bin=${object}`],
		{ stdio: "inherit" },
	);
	execFileSync(
		zig,
		["cc", "-shared", ...targetArgs, "-Wl,-undefined,dynamic_lookup", "-Wl,-S", object, "-o", out],
		{ stdio: "inherit" },
	);
} else if (platformArch.startsWith("win32-")) {
	const work = mkdtempSync(join(tmpdir(), "keyv-beat-"));
	const def = join(work, "node.def");
	const lib = join(work, "node.lib");
	writeFileSync(def, `LIBRARY node.exe\nEXPORTS\n${napiSymbols.join("\n")}\n`);
	execFileSync(zig, ["dlltool", "-d", def, "-l", lib, "-m", "i386:x86-64"], {
		stdio: "inherit",
	});
	execFileSync(
		zig,
		[
			"build-lib",
			source,
			"-dynamic",
			"-fPIC",
			"-O",
			"ReleaseFast",
			"-lc",
			"-fstrip",
			...targetArgs,
			...cpuArgs,
			lib,
			`-femit-bin=${out}`,
		],
		{ stdio: "inherit" },
	);
} else {
	execFileSync(
		zig,
		[
			"build-lib",
			source,
			"-dynamic",
			"-fPIC",
			"-O",
			"ReleaseFast",
			"-lc",
			"-fstrip",
			...targetArgs,
			...cpuArgs,
			`-femit-bin=${out}`,
		],
		{ stdio: "inherit" },
	);
}

console.log(`built ${out}`);
