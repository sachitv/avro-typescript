import { throwInvalidError } from "../error.ts";
import type { Type } from "../type.ts";
import { FixedType } from "../complex/fixed_type.ts";
import { hasField } from "../complex/has_field.ts";
import type { RecordField } from "../complex/record_field.ts";
import {
  CompiledReaderStrategy,
  type CompiledSyncReader,
  type CompiledSyncRecordBlockReader,
  compiledSyncRecordReader,
  type CompiledSyncRecordReaderProvider,
  type RecordReaderContext,
} from "../complex/record_reader_strategy.ts";
import type { FieldMapping } from "../complex/record_resolver.ts";
import {
  checkedSyncRecordWriter,
  type CheckedSyncRecordWriterProvider,
  type CompiledSyncWriter,
  CompiledWriterStrategy,
  type RecordWriterContext,
} from "../complex/record_writer_strategy.ts";
import { getWrappedBranchName, UnionType } from "../complex/union_type.ts";
import {
  kindOfBranch,
  kindOfValue,
  type ValueKind,
} from "../complex/value_kind.ts";
import { BooleanType } from "../primitive/boolean_type.ts";
import { BytesType } from "../primitive/bytes_type.ts";
import { DoubleType } from "../primitive/double_type.ts";
import { FloatType } from "../primitive/float_type.ts";
import { IntType } from "../primitive/int_type.ts";
import { LongType } from "../primitive/long_type.ts";
import { NullType } from "../primitive/null_type.ts";
import {
  SAFE_LONG_CONTEXT,
  SafeLongType,
} from "../primitive/safe_long_type.ts";
import { StringType } from "../primitive/string_type.ts";
import type { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type { CheckedSyncWriter, Codegen } from "./codegen.ts";

/**
 * The names of tap methods for the types that are a single tap call. They are
 * looked up by the exact class: a subclass may read or write in its own way.
 */
const TAP_METHODS = new Map<unknown, string>([
  [BooleanType, "Boolean"],
  [IntType, "Int"],
  [LongType, "Long"],
  [FloatType, "Float"],
  [DoubleType, "Double"],
  [BytesType, "Bytes"],
  [StringType, "String"],
]);

/** The test in generated code for a valid value `v` of such a type. */
const CHECKS = new Map<unknown, (v: string, source: Source) => string>([
  [BooleanType, (v) => `typeof ${v} === "boolean"`],
  // Only an int32 survives `| 0` unchanged.
  [IntType, (v) => `typeof ${v} === "number" && (${v} | 0) === ${v}`],
  [
    LongType,
    (v) => `typeof ${v} === "bigint" && BigInt.asIntN(64, ${v}) === ${v}`,
  ],
  [SafeLongType, (v) => `Number.isSafeInteger(${v})`],
  [FloatType, (v) => `typeof ${v} === "number"`],
  [DoubleType, (v) => `typeof ${v} === "number"`],
  [BytesType, (v) => `${v} instanceof Uint8Array`],
  [StringType, (v) => `typeof ${v} === "string"`],
]);

/** Reads a long as a number. This tap method throws if it is not exact. */
const READ_SAFE_LONG = `t.readLength("${SAFE_LONG_CONTEXT}")`;

/** Reads `t` as a wider type, by the reader's and then the writer's class. */
const PROMOTIONS = new Map<unknown, Map<unknown, string>>([
  [
    LongType,
    new Map<unknown, string>([
      [IntType, "BigInt(t.readInt())"],
      [SafeLongType, "t.readLong()"],
    ]),
  ],
  [
    SafeLongType,
    new Map<unknown, string>([
      [IntType, "t.readInt()"],
      [LongType, READ_SAFE_LONG],
      [SafeLongType, READ_SAFE_LONG],
    ]),
  ],
  [FloatType, new Map([[IntType, "Math.fround(t.readInt())"]])],
  [
    DoubleType,
    new Map<unknown, string>([
      [IntType, "t.readInt()"],
      [LongType, "Number(t.readLong())"],
      [SafeLongType, "Number(t.readLong())"],
      [FloatType, "t.readFloat()"],
    ]),
  ],
]);

/**
 * With more fields or branches than this, generated code is not used: it is no
 * faster than the shared code by then, and it takes long to make. V8 is much
 * slower with object literals of 128 properties or more.
 */
const MAX_FIELDS_TO_READ = 127;
const MAX_FIELDS_TO_WRITE = 500;
const MAX_BRANCHES = 500;

/**
 * How many fields one function writes. V8 never optimizes functions above some
 * size, which makes them about five times slower. Depending on the types, that
 * is the size of 300 fields or more.
 */
const MAX_FIELDS_PER_FUNCTION = 100;

/**
 * How many records inside each other are made at once. Any further ones are made
 * when a value first gets there, so that a schema which is nested very deeply
 * does not exceed the call stack.
 */
const MAX_DEPTH = 16;

/**
 * How many characters of code are made in total, where each function counts as
 * at least some. Types that come later use the shared code. Without a limit, a
 * program that keeps making types of new schemas could run out of memory: Deno
 * never frees what `new Function` made, about 3 bytes for each character.
 */
const MAX_TOTAL_CODE = 5_000_000;
const MIN_CODE_PER_FUNCTION = 500;

/** Stands for -0 as the key of a map, which would take it for 0. */
const NEGATIVE_ZERO = Symbol("-0");

/**
 * The source of one generated function: `t` is its tap, and `$0`, `$1` and so on
 * are the objects it uses.
 *
 * Schemas can come from files that are not trusted. Everything in the source is
 * a constant of this module, a number, or a name in quotes from
 * {@link quote}. Never add a string of the schema in any other way.
 */
export class Source {
  readonly #values: unknown[] = [];
  readonly #names = new Map<unknown, string>();
  readonly #functions: string[] = [];

  /**
   * Starts an empty source.
   * @param isDeep Whether to leave records inside this one for later.
   */
  constructor(readonly isDeep: boolean) {}

  /** Returns the name to use for an object. */
  bind(value: unknown): string {
    const key = Object.is(value, -0) ? NEGATIVE_ZERO : value;
    let name = this.#names.get(key);
    if (name === undefined) {
      name = `$${this.#values.push(value) - 1}`;
      this.#names.set(key, name);
    }
    return name;
  }

  /** Adds a function next to the main one and returns its name. */
  declare(parameters: string, body: string): string {
    const name = `f${this.#functions.length}`;
    this.#functions.push(`function ${name}(${parameters}) {\n${body}\n}`);
    return name;
  }

  /**
   * Adds a constructor of plain objects and returns its name. Nothing about
   * these objects tells that they have one.
   */
  declareConstructor(parameters: string, body: string): string {
    const name = this.declare(parameters, body);
    this.#functions.push(`${name}.prototype = Object.prototype;`);
    return name;
  }

  /** Returns the code that makes the function out of the objects. */
  finish(parameters: string, body: string): string {
    return `"use strict";\n${
      this.#functions.join("\n")
    }\nreturn function (${parameters}) {\n${body}\n};`;
  }

  /** Runs that code. Throws when the runtime does not allow it. */
  evaluate<T>(code: string): T {
    return new Function(...this.#names.values(), code)(...this.#values);
  }
}

/** Writes a name from the schema as a string in the source. */
function quote(name: string): string {
  return JSON.stringify(name);
}

/**
 * Like {@link objectLiteral}, for objects of which a caller is likely to keep
 * many: the records of an array, and the wrappers of union values.
 *
 * It calls a constructor, which makes the same object as a literal would. V8
 * keeps count of how long the objects of each literal live, and when it takes
 * them for long-lived, it puts them where they cost far more to clean up. That
 * made reading up to twice as slow, in about half of all runs. Single records
 * are literals all the same, as a call for each makes reading files slower.
 */
function newObject(
  properties: [name: string, value: string][],
  source: Source,
): string {
  const names = properties.map(([name]) => name);
  if (names.length === 0 || names.some(isInheritedName)) {
    return objectLiteral(properties);
  }
  const parameters = names.map((_, i) => `p${i}`);
  const literal = objectLiteral(names.map((name, i) => [name, parameters[i]!]));
  const values = properties.map(([, value]) => value);
  return `new ${
    source.declareConstructor(
      parameters.join(", "),
      // An assignment could run into a setter that was added to all objects.
      `if (${inheritsAny(names)}) return ${literal};\n` +
        names.map((name, i) => `this[${quote(name)}] = ${parameters[i]};`)
          .join("\n"),
    )
  }(${values.join(", ")})`;
}

/** Writes an object with these properties, given as names and expressions. */
function objectLiteral(properties: [name: string, value: string][]): string {
  return `{ ${
    properties.map(([name, value]) =>
      // Without the brackets, this one name would set the prototype.
      `${name === "__proto__" ? `["__proto__"]` : quote(name)}: ${value}`
    ).join(", ")
  } }`;
}

function isRecordType(
  type: Type,
): type is
  & Type
  & CompiledSyncRecordReaderProvider
  & CheckedSyncRecordWriterProvider {
  return compiledSyncRecordReader in type;
}

/** Whether a type is a union whose code can be part of that of others. */
function isUnionType(type: Type): type is UnionType {
  return type.constructor === UnionType &&
    (type as UnionType).getBranches().length <= MAX_BRANCHES;
}

/** Returns an expression that reads a value from `t`. */
function readExpression(type: Type, source: Source): string {
  if (type.constructor === NullType) {
    return "null";
  }
  const method = TAP_METHODS.get(type.constructor);
  if (method) {
    return `t.read${method}()`;
  }
  if (type.constructor === SafeLongType) {
    return READ_SAFE_LONG;
  }
  if (type.constructor === FixedType) {
    return `t.readFixed(${(type as FixedType).getSize()})`;
  }
  if (isRecordType(type) && !source.isDeep) {
    return `${source.bind(type[compiledSyncRecordReader]())}(t)`;
  }
  if (isUnionType(type)) {
    return `${source.declare("t", unionReaderBody(type, source))}(t)`;
  }
  return `${source.bind(type)}.readSync(t)`;
}

/** Returns the fields of a record and the expressions that read them. */
function readFields(
  { fieldNames, fieldTypes }: RecordReaderContext,
  source: Source,
): [name: string, value: string][] {
  return fieldNames.map((name, i) => {
    return [name, readExpression(fieldTypes[i]!, source)];
  });
}

function unionReaderBody(type: UnionType, source: Source): string {
  const cases = type.getBranches().map(
    ({ name, isNull, type: branchType }, index) => {
      const value = isNull ? "null" : readExpression(branchType, source);
      return `case ${index}: return ${
        isNull || !type.isWrapped() ? value : newObject([[name, value]], source)
      };`;
    },
  );
  return `const index = t.readInt();
switch (index) {
${cases.join("\n")}
default: throw new Error("Invalid union index: " + index);
}`;
}

/** Returns a statement that skips a value of `t`. */
function skipStatement(type: Type, source: Source): string {
  if (type.constructor === NullType) {
    return "";
  }
  const method = TAP_METHODS.get(type.constructor);
  return method ? `t.skip${method}();` : `${source.bind(type)}.skipSync(t);`;
}

/** Returns an expression that reads a field which another schema wrote. */
function resolvedExpression(
  { resolver, writerField }: FieldMapping,
  readerType: Type,
  source: Source,
): string {
  const writerType = writerField.getType();
  if (!resolver) {
    return readExpression(writerType, source);
  }
  const readerClass = readerType.constructor;
  const writerClass = writerType.constructor;
  if (readerClass === writerClass && TAP_METHODS.has(readerClass)) {
    return readExpression(writerType, source);
  }
  return PROMOTIONS.get(readerClass)?.get(writerClass) ??
    `${source.bind(resolver)}.readSync(t)`;
}

/**
 * Returns an expression for a field's default. An object is made again for each
 * record, so that changing one record does not change others.
 */
function defaultExpression(field: RecordField, source: Source): string {
  const value = field.getDefault();
  return typeof value === "object" && value !== null
    ? `${source.bind(field)}.getDefault()`
    : source.bind(value);
}

/**
 * Returns a statement that checks and writes the variable `v`. It runs `invalid`
 * for a value that does not fit, but values inside `v` can also throw.
 */
function checkedWrite(
  type: Type,
  v: string,
  invalid: string,
  source: Source,
): string {
  if (type.constructor === NullType) {
    return `if (${v} !== null) ${invalid}`;
  }
  const check = CHECKS.get(type.constructor)?.(v, source);
  if (check) {
    // Other taps than the one that this is for have no method for these longs.
    const method = type.constructor === SafeLongType
      ? "SafeLong"
      : TAP_METHODS.get(type.constructor)!;
    return `if (${check}) t.write${method}(${v}); else ${invalid}`;
  }
  if (type.constructor === FixedType) {
    const size = (type as FixedType).getSize();
    return `if (${v} instanceof Uint8Array && ${v}.length === ${size}) t.writeFixed(${v}); else ${invalid}`;
  }
  let write: string;
  if (isRecordType(type) && !source.isDeep) {
    write = `${source.bind(type[checkedSyncRecordWriter]())}(t, ${v})`;
  } else if (isUnionType(type)) {
    write = `${
      source.declare("t, value", unionWriterBody(type, source))
    }(t, ${v})`;
  } else {
    write = `${source.bind(type)}.writeSyncChecked(t, ${v})`;
  }
  return `if (${v} !== undefined) ${write}; else ${invalid}`;
}

/** The test in generated code for the kind of the variable `v`. */
const KIND_TESTS = new Map<ValueKind | undefined, (source: Source) => string>([
  ["null", () => "v === null"],
  ["boolean", () => `typeof v === "boolean"`],
  ["number", () => `typeof v === "number"`],
  ["bigint", () => `typeof v === "bigint"`],
  ["string", () => `typeof v === "string"`],
  ["bytes", () => "v instanceof Uint8Array"],
  ["array", () => "Array.isArray(v)"],
  ["map", () => "v instanceof Map"],
  ["date", () => "v instanceof Date"],
  ["object", (source) => `${source.bind(kindOfValue)}(v) === "object"`],
  // Any other value, for a type that this library does not define.
  [undefined, () => "v !== null && v !== undefined"],
]);

/** Starts a union writer: finds the branch, whose index is written first. */
function unionCases(
  type: UnionType,
  source: Source,
  writeBranch: (type: Type) => string,
): string {
  const branches = type.getBranches();
  if (!type.isWrapped()) {
    const cases = branches.map((branch, index) =>
      `if (${KIND_TESTS.get(kindOfBranch(branch))!(source)}) {
t.writeInt(${index});
${writeBranch(branch.type)}
return;
}`
    );
    return `const v = value;\n${cases.join("\n")}`;
  }
  const cases: string[] = [];
  for (const [name, index] of type.getBranchIndices()) {
    if (!branches[index]!.isNull) {
      cases.push(`case ${quote(name)}: {
const v = value[${quote(name)}];
if (v === undefined) break;
t.writeInt(${index});
${writeBranch(branches[index]!.type)}
return;
}`);
    }
  }
  const nullIndex = branches.findIndex(({ isNull }) => isNull);
  const writeNull = nullIndex < 0
    ? ""
    : `if (value === null) { t.writeInt(${nullIndex}); return; }\n`;
  return `${writeNull}switch (${source.bind(getWrappedBranchName)}(value)) {
${cases.join("\n")}
}`;
}

function unionWriterBody(type: UnionType, source: Source): string {
  const invalid = `${source.bind(throwInvalidError)}([], value, ${
    source.bind(type)
  });`;
  const cases = unionCases(
    type,
    source,
    (branch) => checkedWrite(branch, "v", invalid, source),
  );
  return `${cases}\n${invalid}`;
}

/** Returns a statement that writes the variable `v` without checking it. */
function uncheckedWrite(type: Type, v: string, source: Source): string {
  if (type.constructor === NullType) {
    return "";
  }
  const method = TAP_METHODS.get(type.constructor);
  if (method) {
    return `t.write${method}(${v});`;
  }
  const other = `${source.bind(type)}.writeSyncUnchecked(t, ${v});`;
  if (!isUnionType(type)) {
    return other;
  }
  const cases = unionCases(
    type,
    source,
    (branch) => uncheckedWrite(branch, "v", source),
  );
  // Anything unusual is left to the type, which has the errors for it.
  const write = source.declare(
    "t, value",
    `${cases}\n${source.bind(type)}.writeSyncUnchecked(t, value);`,
  );
  return `${write}(t, ${v});`;
}

/**
 * Whether every object has something by this name, such as `toString`. Whether a
 * record has such a field cannot be told from its value.
 */
function isInheritedName(name: string): boolean {
  return name in Object.prototype;
}

/** Returns an expression that tells whether every object has one of these. */
function inheritsAny(names: string[]): string {
  return names.map((name) => `${quote(name)} in Object.prototype`).join(" || ");
}

/**
 * Returns a statement that leaves the record to the shared code while
 * `Object.prototype` has something by the name of a field, which a program or
 * an attack can add at any time. The rest of the code would take it for the
 * value of a field that is missing. V8 only looks for these names again after
 * `Object.prototype` has changed.
 */
function pollutionGuard(
  names: string[],
  fallback: (tap: DirectSyncWritableTap, record: never) => void,
  source: Source,
): string {
  const ownNames = names.filter((name) => !isInheritedName(name));
  return ownNames.length === 0
    ? ""
    : `if (${inheritsAny(ownNames)}) return ${
      source.bind(fallback)
    }(t, record);\n`;
}

/** Makes the code of types with `new Function`. */
export class FunctionCodegen implements Codegen {
  #isRefused = false;
  #depth = 0;
  #codeLeft: number;

  /**
   * Creates a generator.
   * @param maxTotalCode How many characters of code to make in total.
   */
  constructor(maxTotalCode = MAX_TOTAL_CODE) {
    this.#codeLeft = maxTotalCode;
  }

  /** Reads records with generated code. */
  readonly readerStrategy: CompiledReaderStrategy = new GeneratedReaderStrategy(
    this,
  );
  /** Writes records with generated code. */
  readonly writerStrategy: CompiledWriterStrategy = new GeneratedWriterStrategy(
    this,
  );

  /**
   * Makes a function, or returns undefined if the runtime does not allow it.
   *
   * There is no test for that beforehand: some runtimes only allow it while an
   * application starts. After the first refusal it is not tried again, as a
   * browser reports each attempt as a violation of the page's security policy.
   * Running out of stack is not a refusal, just a bad moment to try.
   */
  generate<T>(
    parameters: string,
    getBody: (source: Source) => string,
  ): T | undefined {
    if (this.#isRefused || this.#codeLeft <= 0) {
      return undefined;
    }
    const source = new Source(this.#depth >= MAX_DEPTH);
    let body: string;
    this.#depth++;
    try {
      body = getBody(source);
    } catch {
      // This looks at types that the data may never use, such as a branch of a
      // union with a mistake in it. The shared code throws if it gets there.
      return undefined;
    } finally {
      this.#depth--;
    }
    // Checked again, as that may have made functions for other types.
    if (this.#isRefused) {
      return undefined;
    }
    const code = source.finish(parameters, body);
    this.#codeLeft -= Math.max(code.length, MIN_CODE_PER_FUNCTION);
    try {
      return source.evaluate<T>(code);
    } catch (error) {
      this.#isRefused = !(error instanceof RangeError);
      return undefined;
    }
  }

  /** Makes the reader of a union. */
  unionReader(type: UnionType): CompiledSyncReader | undefined {
    return isUnionType(type)
      ? this.generate("t", (source) => unionReaderBody(type, source))
      : undefined;
  }

  /** Makes the writer of a union that checks values. */
  unionWriter(type: UnionType): CheckedSyncWriter | undefined {
    return isUnionType(type)
      ? this.generate("t, value", (source) => unionWriterBody(type, source))
      : undefined;
  }

  /** Makes a reader for records written with another schema. */
  recordResolver(
    mappings: readonly FieldMapping[],
    readerFields: readonly RecordField[],
  ): CompiledSyncReader | undefined {
    if (Math.max(mappings.length, readerFields.length) > MAX_FIELDS_TO_READ) {
      return undefined;
    }
    return this.generate("t", (source) => {
      const statements: string[] = [];
      const properties: [string, string][] = [];
      const missing = new Set(readerFields);
      mappings.forEach((mapping, i) => {
        const field = readerFields[mapping.readerIndex];
        if (!field) {
          statements.push(skipStatement(mapping.writerField.getType(), source));
          return;
        }
        const value = resolvedExpression(mapping, field.getType(), source);
        statements.push(`const v${i} = ${value};`);
        properties.push([field.getName(), `v${i}`]);
        missing.delete(field);
      });
      for (const field of missing) {
        properties.push([field.getName(), defaultExpression(field, source)]);
      }
      return `${statements.join("\n")}\nreturn ${objectLiteral(properties)};`;
    });
  }
}

/**
 * Reads records with a function made for each. It goes by the types of the
 * fields, so it does not use the given field readers unless it has to fall back.
 */
class GeneratedReaderStrategy extends CompiledReaderStrategy {
  readonly #codegen: FunctionCodegen;

  constructor(codegen: FunctionCodegen) {
    super();
    this.#codegen = codegen;
  }

  public override assembleSyncRecordReader(
    context: RecordReaderContext,
    fieldReaders: CompiledSyncReader[],
  ): CompiledSyncReader {
    const generated = context.fieldNames.length > MAX_FIELDS_TO_READ
      ? undefined
      : this.#codegen.generate<CompiledSyncReader>(
        "t",
        (source) => `return ${objectLiteral(readFields(context, source))};`,
      );
    return generated ?? super.assembleSyncRecordReader(context, fieldReaders);
  }

  public override assembleSyncRecordBlockReader(
    context: RecordReaderContext,
    fieldReaders: CompiledSyncReader[],
  ): CompiledSyncRecordBlockReader | undefined {
    const generated = context.fieldNames.length > MAX_FIELDS_TO_READ
      ? undefined
      : this.#codegen.generate<CompiledSyncRecordBlockReader>(
        "t, result, start, count",
        (source) =>
          `for (let i = start; i < start + count; i++) {
result[i] = ${newObject(readFields(context, source), source)};
}`,
      );
    return generated ?? this.createSyncRecordBlockReader(context, fieldReaders);
  }
}

/** Writes records with a function made for each. */
class GeneratedWriterStrategy extends CompiledWriterStrategy {
  readonly #codegen: FunctionCodegen;

  constructor(codegen: FunctionCodegen) {
    super();
    this.#codegen = codegen;
  }

  public override assembleSyncRecordWriter(
    context: RecordWriterContext,
    fieldWriters: CompiledSyncWriter[],
  ): CompiledSyncWriter {
    const fallback = super.assembleSyncRecordWriter(context, fieldWriters);
    if (context.validate || context.fieldNames.length > MAX_FIELDS_TO_WRITE) {
      return fallback;
    }
    return this.#codegen.generate<CompiledSyncWriter>(
      "t, record",
      (source) =>
        pollutionGuard(context.fieldNames, fallback, source) +
        uncheckedRecordBody(context, fieldWriters, source),
    ) ?? fallback;
  }

  public override assembleCheckedSyncRecordWriter(
    context: RecordWriterContext,
  ): CheckedSyncWriter {
    const fallback = super.assembleCheckedSyncRecordWriter(context);
    if (context.fieldNames.length > MAX_FIELDS_TO_WRITE) {
      return fallback;
    }
    return this.#codegen.generate<CheckedSyncWriter>(
      "t, record",
      (source) =>
        pollutionGuard(context.fieldNames, fallback, source) +
        checkedRecordBody(context, source),
    ) ?? fallback;
  }
}

/** Joins the statements that write fields, in several functions if needed. */
function joinFieldWrites(statements: string[], source: Source): string {
  if (statements.length <= MAX_FIELDS_PER_FUNCTION) {
    return statements.join("\n");
  }
  const calls: string[] = [];
  for (let i = 0; i < statements.length; i += MAX_FIELDS_PER_FUNCTION) {
    const part = statements.slice(i, i + MAX_FIELDS_PER_FUNCTION).join("\n");
    calls.push(`${source.declare("t, record", part)}(t, record);`);
  }
  return calls.join("\n");
}

function checkedRecordBody(
  context: RecordWriterContext,
  source: Source,
): string {
  const { fieldNames, fieldTypes, recordType } = context;
  const writeField = source.bind((
    tap: Parameters<CheckedSyncWriter>[0],
    record: Record<string, unknown>,
    index: number,
  ) => CompiledWriterStrategy.writeCheckedField(context, tap, record, index));
  // Takes the value, as a getter could return another one the next time.
  const writeOther = source.bind((
    tap: Parameters<CheckedSyncWriter>[0],
    record: Record<string, unknown>,
    index: number,
    value: unknown,
  ) =>
    hasField(record, fieldNames[index]!)
      ? fieldTypes[index]!.writeSyncChecked(tap, value)
      : CompiledWriterStrategy.writeMissingField(context, tap, index)
  );
  const statements = fieldNames.map((name, i) => {
    // For a field that is missing, and so may have a default, or is invalid.
    // Reading the value before looking for the field is up to twice as fast.
    // Only a Proxy that returns or throws something for it could tell.
    return isInheritedName(name)
      ? `${writeField}(t, record, ${i});`
      : `const v${i} = record[${quote(name)}];\n${
        checkedWrite(
          fieldTypes[i]!,
          `v${i}`,
          `${writeOther}(t, record, ${i}, v${i});`,
          source,
        )
      }`;
  });
  return `if (typeof record !== "object" || record === null || Array.isArray(record)) {
${source.bind(throwInvalidError)}([], record, ${source.bind(recordType)});
}
${joinFieldWrites(statements, source)}`;
}

function uncheckedRecordBody(
  context: RecordWriterContext,
  fieldWriters: CompiledSyncWriter[],
  source: Source,
): string {
  const { fieldNames, fieldTypes, fieldDefaultGetters } = context;
  const hasDefaults = fieldDefaultGetters.some((getter) => getter);
  const statements = fieldNames.map((name, i) => {
    const value = `record[${quote(name)}]`;
    const getDefault = fieldDefaultGetters[i];
    const isPresent = `${source.bind(hasField)}(record, ${quote(name)})`;
    const other = getDefault ? `${source.bind(getDefault)}()` : "undefined";
    let statement: string;
    if (hasDefaults && isInheritedName(name)) {
      // Every object has a value by this name, so look for the field first.
      statement = `const v${i} = ${isPresent} ? ${value} : ${other};\n`;
    } else if (getDefault) {
      // Looking for the field is only needed when it could be missing.
      statement = `let v${i} = ${value};
if (v${i} === undefined && !${isPresent}) v${i} = ${other};\n`;
    } else {
      statement = `const v${i} = ${value};\n`;
    }
    const type = fieldTypes[i]!;
    return statement +
      (isRecordType(type)
        ? `${source.bind(fieldWriters[i])}(t, v${i});`
        : uncheckedWrite(type, `v${i}`, source));
  });
  return joinFieldWrites(statements, source);
}
