import type { ProtocolLike } from "../../rpc/definitions/protocol_definitions.ts";
import {
  type MetadataInit,
  toRequiredMetadataMap,
} from "../../rpc/protocol/wire_format/metadata.ts";
import { SchemaJSONScope } from "../../schemas/schema_json_scope.ts";
import { NamedType } from "../../schemas/complex/named_type.ts";
import { getNamedType } from "../../schemas/internal/get_named_type.ts";
import type { JSONType, Type } from "../../schemas/type.ts";
import { isNestedType } from "../../type/create_type.ts";

/** TextEncoder instance for encoding strings to UTF-8 bytes. */
export const textEncoder = new TextEncoder();
/** TextDecoder instance for decoding UTF-8 bytes to strings. */
export const textDecoder = new TextDecoder();

/**
 * Normalizes a protocol name by prepending the namespace if the name does not already contain a dot.
 * @param name The protocol name.
 * @param namespace Optional namespace to prepend.
 * @returns The normalized protocol name.
 */
export function normalizeProtocolName(
  name: string,
  namespace?: string,
): string {
  // After a last dot there would be no name either, and before a first one no
  // namespace.
  if (!name || name.startsWith(".") || name.endsWith(".")) {
    throw new Error("missing protocol name");
  }
  if (namespace && !name.includes(".")) {
    return `${namespace}.${name}`;
  }
  return name;
}

/**
 * Returns the namespace of a full name: what comes before its last dot.
 * @param fullName The name to look at.
 * @returns The namespace, which is empty for a name without one.
 */
export function namespaceOf(fullName: string): string {
  return fullName.slice(0, Math.max(0, fullName.lastIndexOf(".")));
}

/**
 * Serializes a protocol to a JSON string containing the protocol name, types, and messages.
 *
 * Each named type is defined where it comes first, and is only a name after
 * that. The specification does not permit a second definition.
 * @param protocol The protocol to stringify.
 * @param declared The types that the protocol defines outside its messages.
 * @returns The JSON string representation of the protocol.
 */
export function stringifyProtocol(
  protocol: ProtocolLike,
  declared: readonly Type[],
): string {
  const scope = new SchemaJSONScope();
  scope.namespace = namespaceOf(protocol.getName());
  // What the messages would define if the types had nothing else.
  const used = new SchemaJSONScope();
  used.namespace = scope.namespace;
  const types: JSONType[] = [];
  const define = (type: Type) => {
    const named = getNamedType(type);
    // One that is defined inside another type is written there, as is one that
    // another type or a message has used before.
    if (
      named && !isNestedType(type) &&
      ![scope, used].some(({ defined }) => defined.has(named.getFullName()))
    ) {
      types.push(type.schemaJSON(scope));
    }
  };
  // Messages cannot refer to a type without a namespace if the protocol has one,
  // so they have to define it themselves. They also define logical types, as
  // they always have: moving those would change the hash of protocols.
  declared.filter((type) =>
    type instanceof NamedType && (type.getNamespace() || !scope.namespace)
  ).forEach(define);
  // Those that no message uses come here too, as the types are before the
  // messages in the text: what both use has to be defined in the types.
  scope.defined.forEach((type, name) => used.defined.set(name, type));
  protocol.getMessages().forEach((message) => message.messageJSON(used));
  declared.forEach(define);
  const messages = new Map<string, unknown>();
  for (const [name, message] of protocol.getMessages()) {
    messages.set(name, message.messageJSON(scope));
  }
  const fullName = protocol.getName();
  // Not as one name with dots: avro-js does not take the namespace from that.
  return JSON.stringify({
    protocol: fullName.slice(fullName.lastIndexOf(".") + 1),
    namespace: scope.namespace || undefined,
    types: types.length ? types : undefined,
    messages: Object.fromEntries(messages),
  });
}

/**
 * Creates metadata with a given ID, optionally copying from a base metadata.
 * @param id The ID to set in the metadata.
 * @param base Optional base metadata to copy from.
 * @returns The new metadata with the ID.
 */
export function metadataWithId(
  id: number,
  base?: MetadataInit | null,
): MetadataInit {
  const map = toRequiredMetadataMap(base);
  map.set("id", int32ToBytes(id));
  return map;
}

/**
 * Converts a 32-bit integer to a Uint8Array of 4 bytes in big-endian order.
 * @param value The integer value to convert.
 * @returns The Uint8Array representation of the integer.
 */
export function int32ToBytes(value: number): Uint8Array {
  const buffer = new ArrayBuffer(4);
  new DataView(buffer).setInt32(0, value, false);
  return new Uint8Array(buffer);
}

/**
 * Converts a Uint8Array to a hexadecimal string representation.
 * @param bytes The bytes to convert.
 * @returns The hexadecimal string.
 */
export function bytesToHex(bytes: Uint8Array): string {
  return Array.from(bytes)
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

/**
 * Checks if two Uint8Arrays are equal by comparing their lengths and contents.
 * @param a The first Uint8Array.
 * @param b The second Uint8Array.
 * @returns True if the arrays are equal, false otherwise.
 */
export function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) {
    return false;
  }
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) {
      return false;
    }
  }
  return true;
}

/**
 * Returns bytes as an ArrayBuffer. Those of a Uint8Array are copied.
 * @param data The bytes.
 * @returns The ArrayBuffer.
 */
export function toArrayBuffer(data: ArrayBuffer | Uint8Array): ArrayBuffer {
  if (data instanceof ArrayBuffer) {
    return data;
  }
  // Not with slice: that of Node's Buffer does not copy, and that of the buffer
  // stays shared if it is a SharedArrayBuffer.
  return new Uint8Array(data).buffer;
}
