import type { ParsedAvroHeader } from "../../serialization/avro_file_parser.ts";

/** A header as recorded: magic and sync marker in hex, and metadata in hex. */
export interface EncodedHeader {
  magic: string;
  meta: Record<string, string>;
  sync: string;
}

/**
 * Names of errors whose message the JavaScript engine builds; only their name
 * is recorded, since the wording changes between engine versions.
 */
export const ENGINE_ERROR_NAMES: ReadonlySet<string> = new Set(["SyntaxError"]);

/** The message recorded in place of an engine-built one. */
export const ENGINE_MESSAGE = "(engine message)";

/**
 * Engine-worded `TypeError` messages, whose wording changes between engine
 * versions. A `TypeError` with any other message is treated as library-built
 * and keeps its message.
 */
export const ENGINE_TYPE_ERROR_PATTERN =
  /is not a function$|Cannot (?:read|set) properties of /;

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

/**
 * Encodes a decoded value as plain JSON that keeps every distinction a digest
 * must see: undefined (JSON writes it as null in arrays), bigints, bytes, maps,
 * dates (as their epoch milliseconds, with an invalid date marked distinctly),
 * and the doubles JSON cannot hold (NaN, the infinities, and negative zero).
 * Map entries keep their decoded order, so a read path that reorders map keys
 * changes the digest, on purpose.
 */
export function encodeValue(value: unknown): unknown {
  if (value === undefined) {
    return { $undefined: true };
  }
  if (typeof value === "bigint") {
    return { $bigint: value.toString() };
  }
  if (
    typeof value === "number" &&
    (!Number.isFinite(value) || Object.is(value, -0))
  ) {
    return { $number: Object.is(value, -0) ? "-0" : String(value) };
  }
  if (value instanceof Uint8Array) {
    return { $bytes: hex(value) };
  }
  if (value instanceof Map) {
    return { $map: [...value].map(([k, v]) => [k, encodeValue(v)]) };
  }
  if (value instanceof Date) {
    const millis = value.getTime();
    return { $date: Number.isNaN(millis) ? "Invalid Date" : millis };
  }
  if (Array.isArray(value)) {
    return value.map(encodeValue);
  }
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [k, encodeValue(v)]),
    );
  }
  return value;
}

/**
 * Orders distinct strings by UTF-16 code units, independent of locale.
 * Metadata keys are unique, so equal strings never meet.
 */
function byCodeUnits(a: string, b: string): number {
  return a < b ? -1 : 1;
}

/**
 * Encodes a parsed header as hex magic, metadata, and sync marker. Metadata
 * keys are sorted, and built with `Object.fromEntries`, which defines own
 * properties, so a key named `__proto__` stays a key.
 */
export function encodeHeader(header: ParsedAvroHeader): EncodedHeader {
  const meta = Object.fromEntries(
    [...header.meta]
      .sort(([a], [b]) => byCodeUnits(a, b))
      .map(([key, value]) => [key, hex(value)] as [string, string]),
  ) as Record<string, string>;
  return { magic: hex(header.magic), meta, sync: hex(header.sync) };
}

/**
 * The recorded form of a thrown value: an error's name, and its message unless
 * the engine built it. Codecs may throw values that are not errors.
 */
export function encodeError(error: unknown): { name: string; message: string } {
  if (!(error instanceof Error)) {
    return { name: "not an Error", message: String(error) };
  }
  const isEngineMessage = ENGINE_ERROR_NAMES.has(error.name) ||
    (error.name === "TypeError" &&
      ENGINE_TYPE_ERROR_PATTERN.test(error.message));
  const message = isEngineMessage ? ENGINE_MESSAGE : error.message;
  return { name: error.name, message };
}

/** The SHA-256 (hex) of a case's file bytes. */
export async function sha256Bytes(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest(
    "SHA-256",
    Uint8Array.from(bytes),
  );
  return hex(new Uint8Array(digest));
}

export async function sha256Hex(text: string): Promise<string> {
  const digest = await crypto.subtle.digest(
    "SHA-256",
    new TextEncoder().encode(text),
  );
  return hex(new Uint8Array(digest));
}

/** The ID a header is stored under: a prefix of its JSON's SHA-256. */
export async function headerId(header: EncodedHeader): Promise<string> {
  return (await sha256Hex(JSON.stringify(header))).slice(0, 16);
}
