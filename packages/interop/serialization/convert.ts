/*
 * Converts between the plain values of generate.ts and those of this library.
 */
import {
  branchName,
  compareUtf8,
  decimalToHex,
  doubleToHex,
  floatToHex,
  hexToDouble,
  hexToFloat,
  type Plain,
  resolveName,
  type Schema,
  toHex,
  toUuid,
} from "./generate.ts";

// deno-lint-ignore no-explicit-any
type Any = any;

/** How a type has its values. */
export interface Options {
  wrapUnions: "always" | "auto";
  longEncoding: "bigint" | "number";
}

type Names = Map<string, Schema>;

const BIGINT_TYPES = [
  "time-micros",
  "timestamp-micros",
  "timestamp-nanos",
  "local-timestamp-micros",
  "local-timestamp-nanos",
];

export function fromHex(hex: string): Uint8Array {
  return Uint8Array.from(
    hex.match(/../g) ?? [],
    (byte) => parseInt(byte, 16),
  );
}

/** Creates an object with own properties, also for a name like `__proto__`. */
function createObject(entries: [string, unknown][]): Record<string, unknown> {
  return Object.fromEntries(entries);
}

/** Converts a plain value to what `type` writes. */
export function toLibrary(
  reference: Schema,
  plain: Plain,
  type: Any,
  names: Names,
  options: Options,
): unknown {
  const schema = resolveName(reference, names);
  const convert = (inner: Schema, value: Plain, innerType: Any) =>
    toLibrary(inner, value, innerType, names, options);
  if (Array.isArray(schema)) {
    const [index, inner] = plain;
    const value = convert(schema[index], inner, type.getTypes()[index]);
    return value === null || !type.isWrapped()
      ? value
      : createObject([[branchName(schema[index]), value]]);
  }
  const { logicalType } = schema;
  if (BIGINT_TYPES.includes(logicalType)) {
    return BigInt(plain);
  }
  switch (logicalType) {
    case "decimal":
      return BigInt.asIntN(plain.length * 4, BigInt(`0x${plain}`));
    case "uuid":
      return schema.type === "fixed" ? toUuid(plain) : plain;
    case "duration": {
      const view = new DataView(fromHex(plain).buffer);
      return {
        months: view.getUint32(0, true),
        days: view.getUint32(4, true),
        millis: view.getUint32(8, true),
      };
    }
    case "timestamp-millis":
      return new Date(Number(plain));
    case "local-timestamp-millis":
      return Number(plain);
  }
  switch (schema.type ?? schema) {
    case "long":
      return options.longEncoding === "number" ? Number(plain) : BigInt(plain);
    case "float":
      return hexToFloat(plain);
    case "double":
      return hexToDouble(plain);
    case "bytes":
    case "fixed":
      return fromHex(plain);
    case "array":
      return plain.map((item: Plain) =>
        convert(schema.items, item, type.getItemsType())
      );
    case "map":
      return new Map(plain.map((
        [key, item]: [string, Plain],
      ) => [key, convert(schema.values, item, type.getValuesType())]));
    case "record":
      return createObject(schema.fields.map((field: Schema, i: number) => [
        field.name,
        convert(field.type, plain[i], type.getFields()[i].getType()),
      ]));
  }
  return plain;
}

/**
 * Converts what `type` has read to a plain value.
 * @throws Error when it has another type than it should.
 */
export function toPlain(
  reference: Schema,
  value: Any,
  type: Any,
  names: Names,
  options: Options,
): Plain {
  const schema = resolveName(reference, names);
  const convert = (inner: Schema, value: unknown, innerType: Any) =>
    toPlain(inner, value, innerType, names, options);
  const check = (isRight: boolean) => {
    if (!isRight) {
      throw new Error(
        `The value of ${JSON.stringify(schema).slice(0, 80)} is a ` +
          Object.prototype.toString.call(value),
      );
    }
  };
  if (Array.isArray(schema)) {
    let index;
    let inner = value;
    if (value === null) {
      index = schema.indexOf("null");
    } else if (type.isWrapped()) {
      const keys = Object.keys(value);
      check(keys.length === 1);
      index = schema.findIndex((branch) => branchName(branch) === keys[0]);
      inner = value[keys[0]];
    } else if (value instanceof Map) {
      // An empty one is also valid for a record without fields.
      index = schema.findIndex((branch) => branch.type === "map");
    } else {
      // Bytes and dates too, but no other type with them takes an empty object.
      const isObject = value instanceof Uint8Array || value instanceof Date;
      index = type.getTypes().findIndex((branch: Any) =>
        branch.isValid(value) && !(isObject && branch.isValid({}))
      );
    }
    check(index >= 0);
    return [index, convert(schema[index], inner, type.getTypes()[index])];
  }
  const { logicalType } = schema;
  if (BIGINT_TYPES.includes(logicalType)) {
    check(typeof value === "bigint");
    return String(value);
  }
  switch (logicalType) {
    case "decimal":
      check(typeof value === "bigint");
      return decimalToHex(value, schema.size);
    case "uuid": {
      check(typeof value === "string");
      if (schema.type !== "fixed") {
        return value;
      }
      const hex = value.replaceAll("-", "");
      check(value === toUuid(hex));
      return hex;
    }
    case "duration": {
      const view = new DataView(new ArrayBuffer(12));
      view.setUint32(0, value.months, true);
      view.setUint32(4, value.days, true);
      view.setUint32(8, value.millis, true);
      return toHex(new Uint8Array(view.buffer));
    }
    case "timestamp-millis":
      check(value instanceof Date);
      return String(value.getTime());
    case "local-timestamp-millis":
      check(typeof value === "number");
      return String(value);
  }
  switch (schema.type ?? schema) {
    case "null":
      check(value === null);
      return null;
    case "boolean":
      check(typeof value === "boolean");
      return value;
    case "int":
      check(typeof value === "number");
      return value;
    case "long":
      check(
        options.longEncoding === "number"
          ? typeof value === "number"
          : typeof value === "bigint",
      );
      return String(value);
    case "float":
      check(typeof value === "number");
      return floatToHex(value);
    case "double":
      check(typeof value === "number");
      return doubleToHex(value);
    case "bytes":
    case "fixed":
      check(value instanceof Uint8Array);
      return toHex(value);
    case "array":
      check(Array.isArray(value));
      return value.map((item: unknown) =>
        convert(schema.items, item, type.getItemsType())
      );
    case "map":
      check(value instanceof Map);
      return [...value].sort(([a], [b]) => compareUtf8(a, b))
        .map((
          [key, item],
        ) => [key, convert(schema.values, item, type.getValuesType())]);
    case "record":
      return schema.fields.map((field: Schema, i: number) => {
        check(Object.hasOwn(value, field.name));
        return convert(
          field.type,
          value[field.name],
          type.getFields()[i].getType(),
        );
      });
  }
  check(typeof value === "string");
  return value;
}

/** Returns a plain value that has 0 wherever this one has -0. */
export function withoutNegativeZeros(
  reference: Schema,
  plain: Plain,
  names: Names,
): Plain {
  const schema = resolveName(reference, names);
  const visit = (inner: Schema, value: Plain) =>
    withoutNegativeZeros(inner, value, names);
  if (Array.isArray(schema)) {
    const [index, value] = plain;
    return [index, visit(schema[index], value)];
  }
  switch (schema.type ?? schema) {
    case "float":
      return plain === "80000000" ? "00000000" : plain;
    case "double":
      return plain === "8000000000000000" ? "0000000000000000" : plain;
    case "array":
      return plain.map((item: Plain) => visit(schema.items, item));
    case "map":
      return plain.map(([key, item]: Plain) => [
        key,
        visit(schema.values, item),
      ]);
    case "record":
      return schema.fields.map((field: Schema, i: number) =>
        visit(field.type, plain[i])
      );
  }
  return plain;
}
