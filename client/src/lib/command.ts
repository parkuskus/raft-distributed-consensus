import type { ExecuteRequest, RequestLogResponse, TransactionCommand } from "@raft/shared";

export type CommandName = Exclude<ExecuteRequest["command"], "transaction">;
export type ParsedInput =
  | { kind: "execute"; command: CommandName; args: string[] }
  | { kind: "request_log" }
  | { kind: "error"; message: string };

export const COMMANDS: Record<CommandName, readonly string[]> = {
  ping: [],
  get: ["key"],
  set: ["key", "value"],
  strln: ["key"],
  del: ["key"],
  append: ["key", "value"],
};

const ALIASES: Record<string, CommandName> = { strlen: "strln" };
// Typographic quotes are accepted so commands can be pasted from documents.
const CLOSING_QUOTE: Record<string, string> = { '"': '"', "'": "'", "“": "”", "”": "”" };

export function resolveCommand(name: string): CommandName | undefined {
  const lower = name.toLowerCase();
  if (lower in COMMANDS) return lower as CommandName;
  return ALIASES[lower];
}

type Token = { text: string; quoted: boolean };

// Call form splits on commas, shell form on whitespace; quoted text is kept verbatim (even when empty).
function tokenize(text: string, mode: "call" | "shell"): string[] | string {
  const tokens: Token[] = [];
  let current: Token | null = null;
  let closing: string | null = null;
  const isSeparator = (char: string) => mode === "call" ? char === "," : /\s/.test(char);

  for (const char of text) {
    if (closing !== null) {
      if (char === closing) closing = null;
      else current!.text += char;
    } else if (char in CLOSING_QUOTE) {
      if (current?.quoted || (current && current.text.trim() !== "")) return "unexpected quote";
      current = { text: "", quoted: true };
      closing = CLOSING_QUOTE[char];
    } else if (isSeparator(char)) {
      if (mode === "call" && !current) return "empty argument";
      if (current) tokens.push(current);
      current = null;
    } else if (/\s/.test(char)) {
      if (current && !current.quoted) current.text += char;
    } else {
      if (current?.quoted) return "unexpected text after quote";
      current ??= { text: "", quoted: false };
      current.text += char;
    }
  }
  if (closing !== null) return "unterminated quote";
  if (current) tokens.push(current);
  else if (mode === "call" && tokens.length > 0) return "empty argument";
  return tokens.map((token) => token.quoted ? token.text : token.text.trim());
}

export function buildExecute(name: string, args: string[]): ParsedInput {
  const command = resolveCommand(name);
  if (!command) return { kind: "error", message: `unknown command "${name}"` };
  const expected = COMMANDS[command].length;
  if (args.length !== expected) {
    const usage = [command, ...COMMANDS[command].map((arg) => `<${arg}>`)].join(" ");
    return { kind: "error", message: `${command} expects ${expected} argument(s): ${usage}` };
  }
  return { kind: "execute", command, args };
}

// Accepts both `set 1 A` and `set("1", "A")` forms.
export function parseInput(text: string): ParsedInput {
  const trimmed = text.trim();
  if (trimmed.length === 0) return { kind: "error", message: "empty command" };
  const call = /^([A-Za-z_-]+)\s*\(([\s\S]*)\)\s*;?$/.exec(trimmed);
  const name = call ? call[1] : /^\S+/.exec(trimmed)![0];
  if (name.toLowerCase().replace("-", "_") === "request_log") {
    const rest = call ? call[2] : trimmed.slice(name.length);
    return rest.trim() === "" ? { kind: "request_log" } : { kind: "error", message: "request_log takes no arguments" };
  }
  const args = tokenize(call ? call[2] : trimmed.slice(name.length), call ? "call" : "shell");
  if (typeof args === "string") return { kind: "error", message: args };
  return buildExecute(name, args);
}

export function parseTransaction(text: string):
  | { kind: "transaction"; operations: TransactionCommand[] }
  | { kind: "error"; message: string } {
  const lines = text.split(/\r?\n/);
  const operations: TransactionCommand[] = [];
  for (const [index, line] of lines.entries()) {
    if (!line.trim()) continue;
    const parsed = parseInput(line);
    if (parsed.kind !== "execute" || !["set", "append", "del"].includes(parsed.command)) {
      return { kind: "error", message: `line ${index + 1} must be set, append, or del` };
    }
    operations.push(parsed.command === "del"
      ? { command: "del", args: [parsed.args[0]] }
      : { command: parsed.command as "set" | "append", args: [parsed.args[0], parsed.args[1]] });
  }
  return operations.length ? { kind: "transaction", operations } :
    { kind: "error", message: "transaction needs at least one write" };
}

export function formatLogSummary({ log, commitIndex, snapshotIndex = 0, snapshotTerm = 0 }:
  Extract<RequestLogResponse, { ok: true }>["result"]): string {
  return `${log.length} retained entries, compacted through #${snapshotIndex} (term ${snapshotTerm}), commitIndex ${commitIndex}`;
}

export function formatCommand(command: CommandName, args: string[]): string {
  return [command, ...args.map((arg) => JSON.stringify(arg))].join(" ");
}

export function formatResult(command: CommandName, result: unknown): string {
  if ((command === "get" || command === "del") && typeof result === "string") return JSON.stringify(result);
  return typeof result === "string" ? result : JSON.stringify(result);
}
