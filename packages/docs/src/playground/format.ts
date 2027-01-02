/*
 * Turns what an example logs into text. Deno, Node and each browser do this in
 * their own way, and the tests compare it with one file.
 */

const MAX_LINE = 72;

/** Formats the arguments of one call of `console.log`. */
export function formatLog(values: unknown[]): string {
  return values
    .map((value) => typeof value === "string" ? value : format(value))
    .join(" ");
}

/** Formats one value the way that `console.log` of Deno does. */
export function format(value: unknown, parents: object[] = []): string {
  switch (typeof value) {
    case "string":
      return JSON.stringify(value);
    case "bigint":
      return `${value}n`;
    case "number":
      return Object.is(value, -0) ? "-0" : String(value);
    case "function":
      return `[Function: ${value.name || "(anonymous)"}]`;
    case "object":
      return value === null ? "null" : formatObject(value, parents);
    default:
      return String(value);
  }
}

function formatObject(value: object, parents: object[]): string {
  if (parents.includes(value)) {
    return "[Circular]";
  }
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? "Invalid Date" : value.toISOString();
  }
  if (value instanceof Error) {
    return `${value.name}: ${value.message}`;
  }
  const inner = [...parents, value];
  if (value instanceof Map) {
    const entries = [...value].map(([key, item]) =>
      `${format(key, inner)} => ${format(item, inner)}`
    );
    return wrap(`Map(${value.size}) {`, entries, "}", parents.length);
  }
  if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
    const items = Array.from(value as Uint8Array, (item) => format(item));
    const name = value.constructor.name;
    return wrap(`${name}(${items.length}) [`, items, "]", parents.length);
  }
  if (value instanceof ArrayBuffer) {
    return `ArrayBuffer { byteLength: ${value.byteLength} }`;
  }
  if (Array.isArray(value)) {
    const items = value.map((item) => format(item, inner));
    return wrap("[", items, "]", parents.length);
  }
  const entries = Object.entries(value).map(([key, item]) => {
    const name = /^[\p{L}_$][\w$]*$/u.test(key) ? key : JSON.stringify(key);
    return `${name}: ${format(item, inner)}`;
  });
  const name = value.constructor?.name ?? "Object";
  const start = name === "Object" ? "{" : `${name} {`;
  return wrap(start, entries, "}", parents.length);
}

/** On one line if it fits, and otherwise with a line for each item. */
function wrap(
  start: string,
  items: string[],
  end: string,
  depth: number,
): string {
  if (items.length === 0) {
    return start + end;
  }
  const line = `${start} ${items.join(", ")} ${end}`;
  if (line.length + depth * 2 <= MAX_LINE && !line.includes("\n")) {
    return line;
  }
  const indent = "  ".repeat(depth);
  const lines = items.map((item) => `${indent}  ${item},\n`);
  return `${start}\n${lines.join("")}${indent}${end}`;
}
