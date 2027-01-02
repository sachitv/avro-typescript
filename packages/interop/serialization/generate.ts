/*
 * Makes schemas, values, and later versions of the schemas from a seed.
 *
 * The values are plain JSON that loses nothing, whatever library reads it:
 *
 *   null, boolean, int    the same
 *   long                  a decimal string
 *   float, double         the bits in hex; every NaN is the usual one
 *   bytes, fixed          hex
 *   string, enum          a string
 *   array                 an array
 *   map                   [[key, value], ...], sorted by the UTF-8 of the key
 *   record                an array with the value of each field
 *   union                 [index of the branch, value]
 */

// deno-lint-ignore no-explicit-any
export type Schema = any;
// deno-lint-ignore no-explicit-any
export type Plain = any;

/** Random numbers that are always the same for a seed (mulberry32). */
export class Random {
  #state: number;

  constructor(seed: number) {
    this.#state = seed >>> 0;
  }

  next(): number {
    let t = this.#state = (this.#state + 0x6D2B79F5) >>> 0;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  }

  /** Returns an integer from 0 up to, but without, the limit. */
  int(limit: number): number {
    return Math.floor(this.next() * limit);
  }

  pick<T>(items: readonly T[]): T {
    return items[this.int(items.length)];
  }

  chance(probability: number): boolean {
    return this.next() < probability;
  }

  bytes(length: number): number[] {
    return Array.from({ length }, () => this.int(256));
  }

  shuffle<T>(items: readonly T[]): T[] {
    return items.map((item) => ({ item, key: this.next() }))
      .sort((a, b) => a.key - b.key).map(({ item }) => item);
  }
}

/** One schema with values, and another schema to read them with. */
export interface Case {
  seed: number;
  schema: Schema;
  names: Map<string, Schema>;
  values: Plain[];
  reader: Schema;
  readerNames: Map<string, Schema>;
}

const PRIMITIVES = [
  "null",
  "boolean",
  "int",
  "long",
  "float",
  "double",
  "bytes",
  "string",
];
/** Names that could clash with something of JavaScript, or of our code. */
const ODD_NAMES = [
  "__proto__",
  "constructor",
  "toString",
  "hasOwnProperty",
  "valueOf",
  "prototype",
  "length",
  "then",
  "default",
  "class",
  "value",
  "tap",
  "v0",
  "i",
  "_",
];

/** Returns the full name of a named type. */
export function fullName(schema: Schema): string {
  return schema.namespace ? `${schema.namespace}.${schema.name}` : schema.name;
}

/** Returns what wraps a value of this branch of a union. */
export function branchName(schema: Schema): string {
  if (typeof schema === "string") {
    return schema;
  }
  return schema.name ? fullName(schema) : schema.type;
}

/** Returns the definition of a type that is only mentioned by its name. */
export function resolveName(
  schema: Schema,
  names: Map<string, Schema>,
): Schema {
  return typeof schema === "string" ? names.get(schema) ?? schema : schema;
}

/**
 * With a loop over the bytes, this took a third of the time of `interop:fuzz`,
 * and `Buffer.from(bytes)` takes 40 times as long for a short array.
 */
export function toHex(bytes: ArrayLike<number>): string {
  return (bytes instanceof Uint8Array ? bytes : Uint8Array.from(bytes)).toHex();
}

const view = new DataView(new ArrayBuffer(8));

export function floatToHex(value: number): string {
  // Not every engine keeps the other bits of a NaN.
  view.setUint32(0, 0x7fc00000);
  if (!Number.isNaN(value)) {
    view.setFloat32(0, value);
  }
  return view.getUint32(0).toString(16).padStart(8, "0");
}

export function doubleToHex(value: number): string {
  view.setUint32(0, 0x7ff80000);
  view.setUint32(4, 0);
  if (!Number.isNaN(value)) {
    view.setFloat64(0, value);
  }
  return view.getBigUint64(0).toString(16).padStart(16, "0");
}

export function hexToFloat(hex: string): number {
  view.setUint32(0, parseInt(hex, 16));
  return view.getFloat32(0);
}

export function hexToDouble(hex: string): number {
  view.setBigUint64(0, BigInt(`0x${hex}`));
  return view.getFloat64(0);
}

/** Compares strings like their UTF-8, which Avro and Java do as well. */
export function compareUtf8(a: string, b: string): number {
  // The order of code points is that of UTF-8.
  const [x, y] = [a, b].map((text) =>
    Array.from(text, (c) => c.codePointAt(0)!)
  );
  const length = Math.min(x.length, y.length);
  for (let i = 0; i < length; i++) {
    if (x[i] !== y[i]) {
      return x[i] - y[i];
    }
  }
  return x.length - y.length;
}

/** Makes random schemas. All their named types are in `names`. */
class SchemaMaker {
  readonly names = new Map<string, Schema>();
  /** Types that are complete, so that anything can refer to them. */
  readonly #complete: string[] = [];
  /** Records that are not, so that only an array, map or union can. */
  readonly #open: string[] = [];
  readonly #random: Random;
  readonly #prefix: string;
  readonly #hasNamespaces: boolean;
  #depth = 0;

  constructor(random: Random, prefix: string, hasNamespaces: boolean) {
    this.#random = random;
    this.#prefix = prefix;
    this.#hasNamespaces = hasNamespaces;
  }

  make(): Schema {
    const random = this.#random;
    const isDeep = this.#depth > 3 || this.names.size > 12;
    const kind = random.int(isDeep ? 12 : 26);
    if (kind < 8) {
      return PRIMITIVES[kind];
    }
    switch (kind) {
      case 8:
        return this.#makeLogical();
      case 9:
        return this.#define({
          type: "enum",
          symbols: this.#makeNames("S", 20, 1 + random.int(6)),
        });
      case 10:
        return this.#define({
          type: "fixed",
          size: random.pick([1, 2, 4, 16, 33]),
        });
      case 11:
        return random.pick(
          this.#complete.length > 0 && random.chance(0.7)
            ? this.#complete
            : PRIMITIVES,
        );
    }
    this.#depth++;
    let schema: Schema;
    if (kind < 15) {
      schema = { type: "array", items: this.#makeInner() };
    } else if (kind < 17) {
      schema = { type: "map", values: this.#makeInner() };
    } else if (kind < 20) {
      schema = this.#makeUnion();
    } else {
      schema = this.makeRecord();
    }
    this.#depth--;
    return schema;
  }

  makeRecord(): Schema {
    const random = this.#random;
    const record = this.#define({ type: "record" }, this.#open);
    const isWide = random.chance(0.05);
    const count = random.chance(0.05)
      ? 0
      : isWide
      ? 20 + random.int(25)
      : 1 + random.int(6);
    this.#depth += isWide ? 2 : 0;
    record.fields = this.#makeNames("f", 99, count).map((name) => {
      const type = random.chance(0.12)
        ? ["null", this.#makeReference()]
        : this.make();
      const isNested = Array.isArray(type) &&
        (Array.isArray(type[1]) || type[1] === "null");
      return {
        name,
        type: isNested ? "int" : type,
        ...random.chance(0.15) &&
          { order: random.pick(["ascending", "descending", "ignore"]) },
      };
    });
    this.#depth -= isWide ? 2 : 0;
    this.#complete.push(this.#open.pop()!);
    return record;
  }

  /** Makes what is in an array or map, which can be a record around it. */
  #makeInner(): Schema {
    return this.#random.chance(0.15) ? this.#makeReference() : this.make();
  }

  #makeReference(): Schema {
    return this.#open.length > 0 ? this.#random.pick(this.#open) : this.make();
  }

  #makeUnion(): Schema {
    const random = this.#random;
    const count = 1 + random.int(5);
    const branches = new Map<string, Schema>();
    if (random.chance(0.6)) {
      branches.set("null", "null");
    }
    for (let i = 0; i < count * 2 && branches.size < count; i++) {
      const branch = this.make();
      if (!Array.isArray(branch) && !branches.has(branchName(branch))) {
        branches.set(branchName(branch), branch);
      }
    }
    return branches.size > 0 ? [...branches.values()] : ["null"];
  }

  #makeLogical(): Schema {
    const random = this.#random;
    const logicalType = random.pick([
      "date",
      "time-millis",
      "time-micros",
      "timestamp-millis",
      "timestamp-micros",
      "timestamp-nanos",
      "local-timestamp-millis",
      "local-timestamp-micros",
      "local-timestamp-nanos",
      "uuid",
      "uuid of a fixed",
      "decimal",
      "decimal of a fixed",
      "duration",
    ]);
    switch (logicalType) {
      case "date":
      case "time-millis":
        return { type: "int", logicalType };
      case "uuid":
        return { type: "string", logicalType };
      case "uuid of a fixed":
        return this.#define({ type: "fixed", size: 16, logicalType: "uuid" });
      case "duration":
        return this.#define({ type: "fixed", size: 12, logicalType });
      case "decimal":
        return {
          type: "bytes",
          logicalType,
          precision: 5 + random.int(40),
          scale: random.int(5),
        };
      case "decimal of a fixed":
        return this.#define({
          type: "fixed",
          size: 16,
          logicalType: "decimal",
          precision: 38,
          scale: random.int(5),
        });
      default:
        return { type: "long", logicalType };
    }
  }

  #define(schema: Schema, list = this.#complete): Schema {
    const definition = {
      ...schema,
      name: `${this.#prefix}${this.names.size}`,
      namespace: this.#hasNamespaces
        ? this.#random.pick(["ns.a", "org.ex"])
        : "",
    };
    this.names.set(fullName(definition), definition);
    list.push(fullName(definition));
    return definition;
  }

  #makeNames(prefix: string, limit: number, count: number): string[] {
    const names = new Set<string>();
    while (names.size < count) {
      names.add(
        this.#random.chance(0.12)
          ? this.#random.pick(ODD_NAMES)
          : prefix + this.#random.int(limit),
      );
    }
    return [...names];
  }
}

const INTS = [
  0,
  1,
  -1,
  63,
  64,
  -64,
  -65,
  8191,
  8192,
  -8193,
  2 ** 20 - 1,
  2 ** 20,
  2 ** 27 - 1,
  2 ** 27,
  2 ** 31 - 1,
  -(2 ** 31),
];
const LONGS = [31n, 34n, 35n, 41n, 48n, 49n, 52n, 53n, 55n, 56n, 62n, 63n]
  .flatMap((bits) => [2n ** bits - 1n, 2n ** bits, -(2n ** bits)])
  .filter((value) => BigInt.asIntN(64, value) === value)
  .concat([0n, 1n, -1n, 63n, 64n]);
const FLOATS = [
  0,
  -0,
  1,
  -1.5,
  NaN,
  Infinity,
  -Infinity,
  // The largest and the smallest float.
  (2 - 2 ** -23) * 2 ** 127,
  2 ** -149,
  0.1,
];
const DOUBLES = [...FLOATS, Number.MAX_VALUE, Number.MIN_VALUE, 2 ** 53];
/** Around the sizes at which our code takes another path. */
const SIZES = [15, 16, 17, 23, 24, 25, 31, 32, 33, 63, 64, 65, 127, 128];
const LARGE_SIZES = [4095, 4096, 4097, 8192, 20_000, 65_535, 65_537];

/** Makes random values for schemas. */
class ValueMaker {
  readonly #random: Random;
  readonly #names: Map<string, Schema>;
  readonly #onlySafeLongs: boolean;
  readonly #onlyFirstBranches: boolean;
  #budget = 0;
  #depth = 0;

  constructor(
    random: Random,
    names: Map<string, Schema>,
    { onlySafeLongs = false, onlyFirstBranches = false },
  ) {
    this.#random = random;
    this.#names = names;
    this.#onlyFirstBranches = onlyFirstBranches;
    this.#onlySafeLongs = onlySafeLongs;
  }

  /** Makes a value with about this many parts at most. */
  make(schema: Schema, budget: number): Plain {
    this.#budget = budget;
    return this.#make(schema);
  }

  #make(reference: Schema): Plain {
    const random = this.#random;
    const schema = resolveName(reference, this.#names);
    this.#budget--;
    const isSmall = this.#budget < 0 || this.#depth > 5;
    if (Array.isArray(schema)) {
      const nullIndex = schema.indexOf("null");
      let index = random.int(schema.length);
      if (this.#onlyFirstBranches) {
        index = 0;
      } else if (isSmall && nullIndex >= 0) {
        index = nullIndex;
      }
      return [index, this.#make(schema[index])];
    }
    const type = schema.type ?? schema;
    if (schema.logicalType) {
      const value = this.#makeLogical(schema);
      if (value !== undefined) {
        return value;
      }
    }
    switch (type) {
      case "null":
        return null;
      case "boolean":
        return random.chance(0.5);
      case "int":
        return random.chance(0.5)
          ? random.pick(INTS)
          : (random.int(2 ** 32) | 0) >> random.int(31);
      case "long":
        return String(this.#makeLong());
      case "float":
        return random.chance(0.4)
          ? floatToHex(random.pick(FLOATS))
          : floatToHex(hexToFloat(toHex(random.bytes(4))));
      case "double":
        return random.chance(0.4)
          ? doubleToHex(random.pick(DOUBLES))
          : doubleToHex(hexToDouble(toHex(random.bytes(8))));
      case "bytes":
        return toHex(random.bytes(this.#makeSize(isSmall)));
      case "string":
        return this.#makeString(this.#makeSize(isSmall));
      case "enum":
        return random.pick(schema.symbols);
      case "fixed":
        return toHex(random.bytes(schema.size));
      case "array":
        return this.#makeItems(
          isSmall ? 0 : random.chance(0.04) ? 2_000 : random.int(6),
          () => this.#make(schema.items),
        );
      case "map": {
        const count = isSmall ? 0 : random.chance(0.02) ? 200 : random.int(5);
        const entries = new Map(this.#makeItems(count, () => [
          random.chance(0.1)
            ? random.pick(ODD_NAMES)
            : this.#makeString(random.int(10)),
          this.#make(schema.values),
        ]));
        return [...entries].sort(([a], [b]) => compareUtf8(a, b));
      }
      case "record":
        return this.#makeItems(
          schema.fields.length,
          (index) => this.#make(schema.fields[index].type),
          Infinity,
        );
    }
    throw new Error(`There is no type ${JSON.stringify(schema)}.`);
  }

  #makeItems<T>(
    count: number,
    make: (index: number) => T,
    overdraft = 3_000,
  ): T[] {
    const items: T[] = [];
    this.#depth++;
    for (let i = 0; i < count && this.#budget > -overdraft; i++) {
      items.push(make(i));
    }
    this.#depth--;
    return items;
  }

  /** Makes a value of types that only accept some values, or need a form. */
  #makeLogical({ type, logicalType, precision }: Schema): Plain {
    const random = this.#random;
    const makeMillis = (limit: number) =>
      String(Math.floor((random.next() - 0.5) * 2 * limit));
    switch (logicalType) {
      case "time-millis":
        return random.int(86_400_000);
      case "time-micros":
        return String(random.int(86_400_000_000));
      case "timestamp-millis":
        // What a Date can have.
        return makeMillis(8.64e15);
      case "local-timestamp-millis":
        return makeMillis(Number.MAX_SAFE_INTEGER);
      case "decimal": {
        const length = 1 + random.int(Math.min(precision, 38));
        const digits = Array.from({ length }, () => random.int(10)).join("");
        const value = random.chance(0.2)
          ? random.pick([0n, 127n, 128n, -128n, -129n, 255n, -1n])
          : BigInt(digits) * (random.chance(0.5) ? 1n : -1n);
        return decimalToHex(value, type === "fixed" ? 16 : undefined);
      }
      case "uuid": {
        const bytes = random.bytes(16);
        // The versions and the variant that are accepted.
        bytes[6] = (1 + random.int(5)) << 4 | bytes[6] & 15;
        bytes[8] = 0x80 | bytes[8] & 0x3f;
        const hex = toHex(bytes);
        return type === "fixed" ? hex : toUuid(hex);
      }
    }
    return undefined;
  }

  #makeLong(): bigint {
    const random = this.#random;
    let value = random.chance(0.4)
      ? random.pick(LONGS)
      : BigInt.asIntN(64, BigInt(`0x${toHex(random.bytes(8))}`)) >>
        BigInt(random.int(63));
    while (this.#onlySafeLongs && !Number.isSafeInteger(Number(value))) {
      value >>= 4n;
    }
    return value;
  }

  #makeSize(isSmall: boolean): number {
    const random = this.#random;
    const size = isSmall
      ? random.int(4)
      : random.chance(0.85)
      ? random.int(8)
      : random.chance(0.6)
      ? random.pick(SIZES)
      : random.chance(0.8)
      ? 200 + random.int(1_200)
      : random.pick(LARGE_SIZES);
    this.#budget -= size >> 6;
    return size;
  }

  #makeString(length: number): string {
    const random = this.#random;
    // Some strings are only ASCII, some nearly, and some have everything.
    const otherChance = random.pick([0, 0.03, 0.75]);
    return Array.from({ length }, () => {
      if (!random.chance(otherChance)) {
        return String.fromCodePoint(random.int(0x80));
      }
      return String.fromCodePoint(random.pick([
        0x80 + random.int(0x780),
        random.pick([0x800, 0x4e2d, 0xd7ff, 0xe000, 0xfeff, 0xfffd, 0xffff]),
        0x10000 + random.int(0x100000),
      ]));
    }).join("");
  }
}

/** Returns the two's complement of a number, in as few bytes as possible. */
export function decimalToHex(value: bigint, size = 1): string {
  while (BigInt.asIntN(size * 8, value) !== value) {
    size++;
  }
  return BigInt.asUintN(size * 8, value).toString(16).padStart(size * 2, "0");
}

export function toUuid(hex: string): string {
  return hex.replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
}

/** In this order, the first branch that can read a number is the closest. */
const NUMBERS = ["int", "long", "float", "double"];

const PROMOTIONS: Record<string, string[]> = {
  int: ["long", "float", "double"],
  long: ["float", "double"],
  float: ["double"],
  string: ["bytes"],
  bytes: ["string"],
};

/** Makes another version of a schema, which mostly can read its data. */
class ReaderMaker {
  readonly names: Map<string, Schema>;
  readonly #random: Random;
  readonly #renamed = new Map<string, string>();
  readonly #hasNamespaces: boolean;
  #added = 0;

  constructor(
    random: Random,
    writerNames: Map<string, Schema>,
    hasNamespaces: boolean,
  ) {
    this.#random = random;
    this.names = new Map(writerNames);
    this.#hasNamespaces = hasNamespaces;
  }

  make(writer: Schema): Schema {
    const random = this.#random;
    if (typeof writer === "string") {
      if (this.names.has(writer)) {
        return this.#renamed.get(writer) ?? writer;
      }
      if (PROMOTIONS[writer] && random.chance(0.25)) {
        return random.pick(PROMOTIONS[writer]);
      }
      return writer !== "null" && random.chance(0.05)
        ? ["null", writer]
        : writer;
    }
    if (Array.isArray(writer)) {
      return this.#makeUnion(writer);
    }
    if (writer.type === "array") {
      return { type: "array", items: this.make(writer.items) };
    }
    if (writer.type === "map") {
      return { type: "map", values: this.make(writer.values) };
    }
    return writer.name ? this.#makeNamed(writer) : writer;
  }

  #makeUnion(writer: Schema[]): Schema {
    const random = this.#random;
    const branches = new Map<string, Schema>();
    for (const branch of writer.flatMap((branch) => this.make(branch))) {
      const name = branchName(branch);
      // One without a logical type can read both, see OTHER_LOGICAL_TYPE_CASE.
      if (
        !branches.has(name) ||
        (branches.get(name)!.logicalType && !branch.logicalType)
      ) {
        branches.set(name, branch);
      }
    }
    let union = [...branches.values()];
    if (random.chance(0.2)) {
      union = random.shuffle(union);
    }
    // Java takes the branch of exactly the same type, and this library the first
    // that can read the value. These are the same in this order, and without
    // both string and bytes. A uuid and a decimal can stay, as neither of these
    // reads the other, see OTHER_LOGICAL_TYPE_CASE.
    const typeOf = (branch: Schema) => branch.type ?? branch;
    const isNumber = (branch: Schema) => NUMBERS.includes(typeOf(branch));
    const numbers = union.filter(isNumber).sort((a, b) =>
      NUMBERS.indexOf(typeOf(a)) - NUMBERS.indexOf(typeOf(b))
    );
    union = union.map((branch) => isNumber(branch) ? numbers.shift() : branch);
    const text = union.find((branch) => typeOf(branch) === "string");
    if (text) {
      union = union.filter((branch) =>
        typeOf(branch) !== "bytes" || (text.logicalType && branch.logicalType)
      );
    }
    if (union.length > 1 && random.chance(0.08)) {
      const index = random.int(union.length);
      const [removed] = union.splice(index, 1);
      // See OTHER_RECORD_CASE.
      const isRecord = (branch: Schema) =>
        (this.names.get(branch) ?? branch).type === "record";
      // See OTHER_LOGICAL_TYPE_CASE. Without a logical type it has to stay too:
      // an empty string is the decimal 0 here, and Java gives its bytes.
      const isOtherLogicalType = (branch: Schema) =>
        branch.logicalType &&
        PROMOTIONS[typeOf(removed)]?.includes(branch.type);
      if (
        isRecord(removed) && union.some(isRecord) ||
        union.some(isOtherLogicalType)
      ) {
        union.splice(index, 0, removed);
      }
    }
    return union.length === 1 && random.chance(0.05) ? union[0] : union;
  }

  #makeNamed(writer: Schema): Schema {
    const random = this.#random;
    const reader = { ...writer };
    if (random.chance(0.15)) {
      reader.name = `${writer.name}R`;
      reader.aliases = [fullName(writer)];
      this.#renamed.set(fullName(writer), fullName(reader));
    }
    this.names.set(fullName(reader), reader);
    if (writer.type === "enum") {
      const symbols = [...writer.symbols];
      if (symbols.length > 1 && random.chance(0.3)) {
        symbols.splice(random.int(symbols.length), 1);
        if (random.chance(0.8)) {
          reader.default = random.pick(symbols);
        }
      }
      reader.symbols = random.chance(0.3) ? ["Znew", ...symbols] : symbols;
    }
    if (writer.type === "record") {
      reader.fields = this.#makeFields(writer.fields);
    }
    return reader;
  }

  #makeFields(writer: Schema[]): Schema[] {
    const random = this.#random;
    let fields = writer.map((field) => ({
      ...field,
      type: this.make(field.type),
      ...random.chance(0.12) &&
        { name: `r_${field.name}`, aliases: [field.name] },
    }));
    if (random.chance(0.3)) {
      fields = fields.filter(() => random.chance(0.75));
    }
    if (random.chance(0.3)) {
      fields = random.shuffle(fields);
    }
    for (let i = random.chance(0.4) ? 1 + random.int(3) : 0; i > 0; i--) {
      const id = this.#added++;
      const maker = new SchemaMaker(random, `A${id}x`, this.#hasNamespaces);
      const type = maker.make();
      maker.names.forEach((schema, name) => this.names.set(name, schema));
      const value = new ValueMaker(random, maker.names, {
        onlySafeLongs: true,
        // The default of a union is for its first branch.
        onlyFirstBranches: true,
      }).make(type, 20);
      fields.splice(random.int(fields.length + 1), 0, {
        name: `added${id}`,
        type,
        default: toDefault(type, value, maker.names),
      });
    }
    return fields;
  }
}

/** Returns the form that the default of a field has in a schema. */
function toDefault(
  reference: Schema,
  value: Plain,
  names: Map<string, Schema>,
): unknown {
  const schema = resolveName(reference, names);
  if (Array.isArray(schema)) {
    return toDefault(schema[value[0]], value[1], names);
  }
  // JSON has no other numbers, and JSON.stringify makes 0 out of -0.
  const toFinite = (number: number) =>
    Number.isFinite(number) ? number + 0 : 1.5;
  switch (schema.type ?? schema) {
    case "long":
      return Number(value);
    case "float":
      return toFinite(hexToFloat(value));
    case "double":
      return toFinite(hexToDouble(value));
    case "bytes":
    case "fixed":
      return value.replace(
        /../g,
        (hex: string) => String.fromCharCode(parseInt(hex, 16)),
      );
    case "array":
      return value.map((item: Plain) => toDefault(schema.items, item, names));
    case "map":
      return Object.fromEntries(
        value.map((
          [key, item]: Plain,
        ) => [key, toDefault(schema.values, item, names)]),
      );
    case "record":
      return Object.fromEntries(
        schema.fields.map((field: Schema, i: number) => [
          field.name,
          toDefault(field.type, value[i], names),
        ]),
      );
  }
  return value;
}

/**
 * Puts the definition of each named type where it is first used, as fields can
 * have moved or be gone.
 */
function defineAtFirstUse(
  schema: Schema,
  names: Map<string, Schema>,
  defined = new Set<string>(),
): Schema {
  const visit = (inner: Schema) => defineAtFirstUse(inner, names, defined);
  if (Array.isArray(schema)) {
    return schema.map(visit);
  }
  const name = typeof schema === "string"
    ? schema
    : schema.name && fullName(schema);
  if (names.has(name)) {
    if (defined.has(name)) {
      return name;
    }
    defined.add(name);
    const definition = { ...names.get(name) };
    if (definition.fields) {
      definition.fields = definition.fields.map((field: Schema) => ({
        ...field,
        type: visit(field.type),
      }));
    }
    return definition;
  }
  if (schema.type === "array") {
    return { ...schema, items: visit(schema.items) };
  }
  return schema.type === "map"
    ? { ...schema, values: visit(schema.values) }
    : schema;
}

/** Makes the case of a seed. Those of even seeds only have safe integers. */
export function makeCase(seed: number): Case {
  // Different ones, so that a change in one does not change all the others.
  const [schemaRandom, valueRandom, readerRandom] = [0, 1, 2]
    .map((i) => new Random(seed * 3 + i));
  const hasNamespaces = seed % 4 < 2;
  const maker = new SchemaMaker(schemaRandom, "N", hasNamespaces);
  const made = schemaRandom.chance(0.7) ? maker.makeRecord() : maker.make();
  const schema = defineAtFirstUse(made, maker.names);
  const values = new ValueMaker(valueRandom, maker.names, {
    onlySafeLongs: hasOnlySafeLongs(seed),
  });
  const readers = new ReaderMaker(readerRandom, maker.names, hasNamespaces);
  const reader = readers.make(schema);
  return {
    seed,
    schema,
    names: maker.names,
    values: Array.from({ length: 5 }, () => values.make(schema, 300)),
    reader: defineAtFirstUse(reader, readers.names),
    readerNames: readers.names,
  };
}

export function hasOnlySafeLongs(seed: number): boolean {
  return seed % 2 === 0;
}

/**
 * A difference to Java that the random cases leave out: in a union, this library
 * takes the first branch that can read the value, as the specification says, and
 * Java the one of the same type.
 */
export const FIRST_BRANCH_CASE: Case = {
  seed: -1,
  schema: "long",
  names: new Map(),
  values: ["0", "1", "-1", "2", "3"],
  reader: ["float", "long"],
  readerNames: new Map(),
};

/**
 * Another one: if the union of the reader has no record of that name, Java takes
 * another record whose fields fit. This library refuses that, as records only
 * match by name in the specification.
 */
export const OTHER_RECORD_CASE: Case = {
  seed: -3,
  schema: ["null", {
    type: "record",
    name: "A",
    fields: [{ name: "a", type: "int" }],
  }],
  names: new Map(),
  values: [[1, [0]], [1, [1]], [1, [-1]], [1, [2]], [1, [3]]],
  reader: ["null", { type: "record", name: "B", fields: [] }],
  readerNames: new Map(),
};

/**
 * Another one: if the union of the reader has lost the branch of a logical type,
 * Java takes another one that the plain type can be promoted to, and reads
 * milliseconds as microseconds here. This library refuses that, as the value
 * would be wrong. Java does the same with the bytes of a decimal and a uuid.
 */
export const OTHER_LOGICAL_TYPE_CASE: Case = {
  seed: -4,
  schema: [
    { type: "int", logicalType: "time-millis" },
    { type: "long", logicalType: "time-micros" },
  ],
  names: new Map(),
  values: [[0, 0], [0, 1], [0, 2], [0, 1000], [0, 86_399_999]],
  reader: [{ type: "long", logicalType: "time-micros" }],
  readerNames: new Map(),
};

/** For this library -0 and 0 are equal. Random values hardly ever show that. */
export const NEGATIVE_ZERO_CASE: Case = {
  seed: -2,
  schema: "float",
  names: new Map(),
  values: ["80000000", "00000000", "80000000", "3f800000", "bf800000"],
  reader: "float",
  readerNames: new Map(),
};
