/**
 * Ruff Delta Gate Plugin (workspace-local, Python only)
 *
 * Runs `ruff check` + `ruff format --check` incrementally on the Python files
 * THIS run changed, and feeds failures back to the model via `appendContext`
 * so the agent fixes them in the same turn instead of finishing dirty.
 *
 * Scope: only files changed since this run's `beforeRun` git snapshot
 * (staged diff + working-tree diff + untracked). Pre-existing violations in
 * untouched files are intentionally out of scope.
 *
 * Enforcement note: `afterRun` cannot block completion (its return value is
 * discarded by the runtime), so the hard gate remains the legacy
 * `.cline/hooks/TaskComplete/TaskComplete.ps1` ({"cancel":true}). This plugin
 * is the early-feedback layer *within* the run; afterRun only logs.
 *
 * Install (documented CLI path, needs `cline` on PATH):
 *   cline plugin install ./.cline/plugins/ruff-delta-gate.ts --cwd .
 * The CLI also auto-discovers `.cline/plugins/*.ts` at workspace root; when
 * the file changes, reload without restarting the hub:
 *   cline hub plugins --reload ruff-delta-gate
 *
 * Fail-open: any infrastructure problem (no git, no ruff, timeout) only logs
 * a warning and never blocks or breaks the run.
 */

import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { isAbsolute, join, relative, resolve, sep } from "node:path";
import type { AgentPlugin } from "@cline/core";

const PY_LAUNCHER = process.platform === "win32" ? "py.exe" : "python3";
const PY_ARGS_PREFIX = process.platform === "win32" ? ["-3.12", "-m", "ruff"] : ["-m", "ruff"];
const GIT_TIMEOUT_MS = 1500;
const RUFF_TIMEOUT_MS = 2600; // hooks have a host timeout (~3s) — stay under it
const MAX_FILES_PER_CHECK = 24;
const MAX_OUTPUT_CHARS = 6000;

let workspaceRoot = "";
/** Files changed at run start — excluded so pre-existing dirty state is not gated. */
let baselineDirty = new Set<string>();
/** relPath -> content hash of the last check, so unchanged files are not re-linted. */
const checkedHashes = new Map<string, string>();
/** Fingerprints of failure texts already fed back this run — avoids repeat spam. */
const reportedHashes = new Set<string>();
let lastFailures = "";
let gateBrokenLogged = false;

type RunResult = { status?: unknown };

function log(message: string): void {
	console.log(`[ruff-delta-gate] ${message}`);
}

function warnOnce(message: string): void {
	if (gateBrokenLogged) return;
	gateBrokenLogged = true;
	console.warn(`[ruff-delta-gate] ${message} — gate disabled for this run (fail-open)`);
}

function normalizeRel(absPath: string): string {
	return relative(workspaceRoot, absPath).split(sep).join("/");
}

/** Run a command synchronously; returns null on spawn failure/timeout. */
function runCommand(
	file: string,
	args: string[],
	cwd: string,
	timeoutMs: number,
): { status: number; stdout: string; stderr: string } | null {
	try {
		const result = spawnSync(file, args, {
			cwd,
			encoding: "utf8",
			timeout: timeoutMs,
			windowsHide: true,
			maxBuffer: 4 * 1024 * 1024,
		});
		if (result.error) return null;
		return { status: result.status ?? -1, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
	} catch {
		return null;
	}
}

/** Changed .py files (staged + unstaged + untracked) as workspace-relative paths. */
function collectChangedPyFiles(): string[] {
	const root = workspaceRoot;
	if (!root || !existsSync(join(root, ".git"))) return [];

	const head = runCommand("git", ["rev-parse", "--verify", "HEAD"], root, GIT_TIMEOUT_MS);
	const diffArgs = head
		? ["diff", "--name-only", "HEAD", "--", "*.py"]
		: ["diff", "--name-only", "--", "*.py"];
	const diff = runCommand("git", diffArgs, root, GIT_TIMEOUT_MS);
	const untracked = runCommand(
		"git",
		["ls-files", "--others", "--exclude-standard", "--", "*.py"],
		root,
		GIT_TIMEOUT_MS,
	);
	if (!diff || !untracked) return [];

	const files = new Set<string>();
	for (const output of [diff.stdout, untracked.stdout]) {
		for (const line of output.split(/\r?\n/)) {
			const rel = line.trim();
			if (rel && existsSync(join(root, rel))) files.add(rel);
		}
	}
	return [...files];
}

function hashFile(absPath: string): string | null {
	try {
		return createHash("sha1").update(readFileSync(absPath)).digest("hex");
	} catch {
		return null;
	}
}

function runRuff(args: string[], cwd: string): { status: number; output: string } | null {
	const result = runCommand(PY_LAUNCHER, [...PY_ARGS_PREFIX, ...args], cwd, RUFF_TIMEOUT_MS);
	if (!result) return null;
	return { status: result.status, output: `${result.stdout}\n${result.stderr}`.trim() };
}

/**
 * Lint the given files; returns failure text, null when they all pass, or
 * undefined when the gate itself cannot run (caller then fail-opens).
 */
function checkFiles(relPaths: string[]): string | null | undefined {
	const check = runRuff(["check", ...relPaths], workspaceRoot);
	if (!check) {
		warnOnce("could not run `ruff check`");
		return undefined;
	}
	const format = runRuff(["format", "--check", ...relPaths], workspaceRoot);
	if (!format) {
		warnOnce("could not run `ruff format --check`");
		return undefined;
	}
	if (check.status === 0 && format.status === 0) return null;

	const sections: string[] = [];
	if (check.status !== 0) sections.push(`--- ruff check (exit ${check.status}) ---\n${check.output}`);
	if (format.status !== 0) sections.push(`--- ruff format --check (exit ${format.status}) ---\n${format.output}`);
	let text = sections.join("\n");
	if (text.length > MAX_OUTPUT_CHARS) text = `${text.slice(0, MAX_OUTPUT_CHARS)}\n… (truncated)`;
	return text;
}

interface ToolCallLike {
	toolName?: unknown;
	name?: unknown;
}

function toolNameOf(toolCall: unknown): string {
	const record = toolCall as ToolCallLike | undefined;
	const name = record?.toolName ?? record?.name;
	return typeof name === "string" ? name : "";
}


const plugin: AgentPlugin = {
	name: "ruff-delta-gate",
	manifest: {
		capabilities: ["hooks"],
	},

	setup(_api, ctx) {
		workspaceRoot = ctx.workspaceInfo?.rootPath ?? process.cwd();
		log(`armed for workspace ${workspaceRoot}`);
	},

	hooks: {
		beforeRun() {
			// Snapshot the pre-existing dirty state so this gate only holds the
			// agent responsible for what THIS run changes.
			baselineDirty = new Set(collectChangedPyFiles());
			checkedHashes.clear();
			reportedHashes.clear();
			lastFailures = "";
			gateBrokenLogged = false;
		},

		afterTool({ toolCall }) {
			const name = toolNameOf(toolCall);
			// Only react to calls that can change files on disk.
			if (name !== "editor" && name !== "run_commands" && name !== "apply_patch") {
				return undefined;
			}
			if (!workspaceRoot) return undefined;

			const changed = collectChangedPyFiles().filter((rel) => !baselineDirty.has(rel));
			if (changed.length === 0) return undefined;

			// Incremental: only (re)check files whose content actually changed.
			const pending: string[] = [];
			for (const rel of changed.slice(0, MAX_FILES_PER_CHECK)) {
				const abs = isAbsolute(rel) ? rel : resolve(workspaceRoot, rel);
				const hash = hashFile(abs);
				if (!hash) continue;
				const key = normalizeRel(abs);
				if (checkedHashes.get(key) === hash) continue;
				checkedHashes.set(key, hash);
				pending.push(rel);
			}
			if (pending.length === 0) return undefined;

			const failures = checkFiles(pending);
			if (failures === undefined) return undefined; // gate broken — fail open
			if (failures === null) {
				lastFailures = "";
				return undefined;
			}

			lastFailures = failures;
			const fingerprint = createHash("sha1").update(failures).digest("hex");
			if (reportedHashes.has(fingerprint)) return undefined; // already reported this run
			reportedHashes.add(fingerprint);

			log(`ruff failed on ${pending.join(", ")} — feeding back to agent`);
			return {
				appendContext:
					`[ruff-delta-gate] Static check FAILED on files changed in this run (${pending.join(", ")}). ` +
					`Fix the issues now (you may run \`py -3.12 -m ruff check @files --fix\` / \`py -3.12 -m ruff format @files\`; ` +
					`--unsafe-fixes is NOT allowed), then re-check and only finish when it passes. Do not report completion while this fails.\n${failures}`,
			};
		},

		afterRun({ result }) {
			// afterRun cannot veto completion — log only. Hard blocking stays in
			// the legacy TaskComplete hook. A final re-check here gives a visible
			// signal in the session log when the turn ends dirty.
			const runResult = result as RunResult | undefined;
			try {
				const changed = collectChangedPyFiles().filter((rel) => !baselineDirty.has(rel));
				if (workspaceRoot && changed.length > 0) {
					const failures = checkFiles(changed.slice(0, MAX_FILES_PER_CHECK));
					if (failures) {
						console.error(
							`[ruff-delta-gate] WARNING: run ended (status=${String(runResult?.status ?? "?")}) ` +
								`with static-check failures on: ${changed.join(", ")}\n${failures}`,
						);
						return;
					}
				}
			} catch {
				// never fail the run from a logging hook
			}
			if (lastFailures) {
				console.error("[ruff-delta-gate] WARNING: last static check in this run failed (see above).");
			}
		},
	},
};

export { plugin };
export default plugin;

