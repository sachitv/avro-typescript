import type { RecordResolverCache } from "./record_resolver_cache.ts";
import { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import { bigIntToSafeNumber } from "../../serialization/conversion.ts";
import { BaseType } from "../base_type.ts";
import { Resolver } from "../resolver.ts";
import type { JSONType, Type } from "../type.ts";
import { SchemaJSONScope } from "../schema_json_scope.ts";
import { type ErrorHook, throwInvalidError } from "../error.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import type { DirectSyncReadableTap } from "../../serialization/direct_tap_sync.ts";
import {
  type CompiledSyncRecordBlockReader,
  compiledSyncRecordBlockReader,
  type CompiledSyncRecordBlockReaderProvider,
} from "./record_reader_strategy.ts";
import { countEmptyValues, countResolvedEmptyValues } from "./empty_values.ts";
import { getFixedByteSize } from "./fixed_byte_size.ts";
import { readBlockCountSync } from "../../serialization/block_count_sync.ts";
import { BooleanType } from "../primitive/boolean_type.ts";
import { DoubleType } from "../primitive/double_type.ts";
import { FloatType } from "../primitive/float_type.ts";
import { IntType } from "../primitive/int_type.ts";
import { LongType } from "../primitive/long_type.ts";
import { StringType } from "../primitive/string_type.ts";

/** What arrays have as their iterator, unless a caller replaces it. */
const arrayIterator = Array.prototype[Symbol.iterator];

/**
 * Item types whose arrays a direct sync tap can fill in bulk. It can also write
 * them that way, except for longs and strings.
 */
type BulkArrayKind = "int" | "long" | "float" | "double" | "boolean" | "string";

/**
 * Most items to allocate for before any are read. Counts come from the data,
 * so a corrupt one must not allocate more than the data can fill.
 */
const MAX_PREALLOCATED_ITEMS = 4096;

/**
 * How many more items to read before checking whether the data has ended. Sync
 * and async use the same, so that both stop at the same item.
 * @param end How many items of the array were read already.
 */
function getRunLength(end: number): number {
  return Math.max(MAX_PREALLOCATED_ITEMS, 3 * end);
}

/** The largest length a JavaScript array can have. */
const MAX_ARRAY_LENGTH = 2 ** 32 - 1;

/**
 * Reads an array in runs of items. A run ends at a block's end, or sooner: it is
 * at most three times the items already read, or {@link MAX_PREALLOCATED_ITEMS}
 * if that is more. A corrupt count therefore reserves little, while a long array
 * is only moved a few times as it grows.
 *
 * @param tap The tap to read from.
 * @param emptyValues How many values each item makes out of no bytes.
 * @param readRun Reads `count` items into `items`, from index `start`. It gets
 * the tap, so that the compiled reader of records can be given as it is: a
 * closure around it would be one more call for each level of a recursive type.
 */
function readItemsSync<T, Tap extends SyncReadableTapLike>(
  tap: Tap,
  emptyValues: number,
  readRun: (tap: Tap, items: T[], start: number, count: number) => void,
): T[] {
  let left = readBlockCountSync(tap, "Array block length", emptyValues);
  assertArrayLength(left);
  let count = Math.min(left, MAX_PREALLOCATED_ITEMS);
  // Reserve slots for the first (and almost always only) block here: growing an
  // empty array via `.length =` measured about 45 ns of overhead per small
  // array, which dominated nested-array reads.
  const items: T[] = new Array(count);
  let end = 0;
  while (count > 0) {
    readRun(tap, items, end, count);
    end += count;
    left -= count;
    // A long block has more runs. If the data has ended, reading the next count
    // throws. Items whose fields a resolver skips do not notice that themselves,
    // as a tap can skip past the end: a wrong count made this read for minutes.
    if (left === 0 || !tap.isValid()) {
      left = readBlockCountSync(tap, "Array block length", emptyValues);
    }
    count = Math.min(left, getRunLength(end));
    if (count > 0) {
      assertArrayLength(end + left);
      items.length = end + count;
    }
  }
  return items;
}

/** Throws for a length that items cannot be stored at. */
function assertArrayLength(length: number): void {
  if (length > MAX_ARRAY_LENGTH) {
    throw new RangeError(`Invalid array length: ${length}`);
  }
}

/**
 * Helper function to read an array from a tap.
 * @param tap The tap to read from.
 * @param readElement Function to read a single element.
 * @param collect Function to collect each read element.
 * @param emptyValues How many values each element makes out of no bytes.
 */
export async function readArrayInto<T>(
  tap: ReadableTapLike,
  readElement: (tap: ReadableTapLike) => Promise<T>,
  collect: (value: T) => void,
  emptyValues = 0,
): Promise<void> {
  let end = 0;
  while (true) {
    const rawCount = await tap.readLong();
    if (rawCount === 0n) {
      break;
    }
    let count = bigIntToSafeNumber(rawCount, "Array block length");
    if (count < 0) {
      // Negative counts signal a size-prefixed block; absolute value is
      // the element count and the trailing long is the block's byte size.
      count = -count;
      await tap.skipLong();
    }
    tap.claimItems?.(count, emptyValues);
    const blockEnd = end + count;
    let runEnd = end + getRunLength(end);
    while (end < blockEnd) {
      if (end === runEnd) {
        // As in readItemsSync: after the end, reading the next count throws.
        if (!(await tap.isValid())) {
          break;
        }
        runEnd += getRunLength(end);
      }
      collect(await readElement(tap));
      end++;
    }
  }
}

/**
 * Parameters for creating an ArrayType.
 */
export interface ArrayTypeParams<T> {
  /** The type of items in the array. */
  items: Type<T>;
  /** Whether to validate during writes. Defaults to true. */
  validate?: boolean;
}

/**
 * Avro `array` type for homogeneous collections of items described by a schema.
 */
export class ArrayType<T = unknown> extends BaseType<T[]> {
  readonly #itemsType: Type<T>;
  #bulkKind: BulkArrayKind | null | undefined = undefined;
  readonly #writeItemChecked = (tap: DirectSyncWritableTap, item: unknown) =>
    this.#itemsType.writeSyncChecked(tap, item as T);
  readonly #writeItemUnchecked = (tap: DirectSyncWritableTap, item: unknown) =>
    this.#itemsType.writeSyncUnchecked(tap, item as T);
  #recordBlockReader: CompiledSyncRecordBlockReader | null | undefined =
    undefined;
  #emptyValues: number | undefined;
  #itemSize: number | null | undefined;

  /**
   * Creates a new ArrayType.
   * @param params The array type parameters.
   */
  constructor(params: ArrayTypeParams<T>) {
    super(params.validate ?? true);
    if (!params.items) {
      throw new Error("ArrayType requires an items type.");
    }
    this.#itemsType = params.items;
  }

  /**
   * Resolves the bulk-read kind for this array's item type, or null when the
   * item type has none and elements must be read one at a time.
   *
   * Detection is structural rather than JSON-based: `toJSON()` fully expands
   * the item schema, which recurses forever on recursive named types, and a
   * named enum or fixed referenced a second time serializes to a bare string
   * that could collide with a primitive name. Logical types wrap their
   * underlying type instead of extending it, so they correctly miss every
   * branch here and keep their own read path.
   *
   * The kind is dispatched with a switch in the block loop rather than
   * resolved to a per-type closure: a closure call site shared by every array
   * type goes polymorphic, which measured about 18% slower on small nested
   * int and string arrays.
   */
  #getBulkKind(): BulkArrayKind | null {
    if (this.#bulkKind === undefined) {
      // Exact classes only: a subclass may read its items in its own way.
      const itemsClass = this.#itemsType.constructor;
      if (itemsClass === IntType) {
        this.#bulkKind = "int";
      } else if (itemsClass === LongType) {
        this.#bulkKind = "long";
      } else if (itemsClass === FloatType) {
        this.#bulkKind = "float";
      } else if (itemsClass === DoubleType) {
        this.#bulkKind = "double";
      } else if (itemsClass === BooleanType) {
        this.#bulkKind = "boolean";
      } else if (itemsClass === StringType) {
        this.#bulkKind = "string";
      } else {
        this.#bulkKind = null;
      }
    }
    return this.#bulkKind;
  }

  /** How many values each item makes out of no bytes. */
  #getEmptyValues(): number {
    return this.#emptyValues ??= countEmptyValues(this.#itemsType);
  }

  /** How many bytes every item takes, or undefined if they differ. */
  #getItemSize(): number | undefined {
    if (this.#itemSize === undefined) {
      this.#itemSize = getFixedByteSize(this.#itemsType) ?? null;
    }
    return this.#itemSize ?? undefined;
  }

  /**
   * Gets the type of items in the array.
   */
  public getItemsType(): Type<T> {
    return this.#itemsType;
  }

  /**
   * Overrides the base check method to validate array values.
   * @param value The value to check.
   * @param errorHook Optional error hook for validation errors.
   * @param path The current path in the schema.
   * @returns True if the value is a valid array of items, false otherwise.
   */
  public override check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    if (!Array.isArray(value)) {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    let isValid = true;
    for (let i = 0; i < value.length; i++) {
      const element = value[i];
      // Optimization: Use push/pop instead of spread to avoid allocating
      // a new array for every element during recursion
      if (errorHook) {
        path.push(String(i));
      }
      const validElement = this.#itemsType.check(
        element,
        errorHook,
        path,
      );
      if (errorHook) {
        path.pop();
      }
      if (!validElement) {
        if (!errorHook) {
          return false;
        }
        isValid = false;
      }
    }
    return isValid;
  }

  /**
   * Writes array without validation.
   */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: T[],
  ): Promise<void> {
    if (value.length > 0) {
      // Use writeInt for block counts that fit in 32-bit range (avoids BigInt overhead)
      if (value.length <= 0x7FFFFFFF) {
        await tap.writeInt(value.length);
      } else {
        await tap.writeLong(BigInt(value.length));
      }
      for (const element of value) {
        await this.#itemsType.writeUnchecked(tap, element);
      }
    }
    // Terminal 0 marker always fits in an int
    await tap.writeInt(0);
  }

  /** Writes the value, checking it on the way. See {@link Type.writeSyncChecked}. */
  public override writeSyncChecked(
    tap: DirectSyncWritableTap,
    value: T[],
  ): void {
    if (!Array.isArray(value)) {
      throwInvalidError([], value, this);
    }
    const count = value.length;
    if (count > 0) {
      tap.writeLength(count);
      const itemsType = this.#itemsType;
      if (!this.#writeItems(tap, value, count, this.#writeItemChecked)) {
        for (let i = 0; i < count; i++) {
          itemsType.writeSyncChecked(tap, value[i]!);
        }
      }
    }
    tap.writeInt(0);
  }

  /**
   * Writes array without validation synchronously.
   */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: T[],
  ): void {
    const count = value.length;
    if (count > 0) {
      // Use writeInt for block counts that fit in 32-bit range (avoids BigInt overhead)
      if (count <= 0x7FFFFFFF) {
        tap.writeInt(count);
      } else {
        tap.writeLong(BigInt(count));
      }
      // Without validation it may be any object with a length. The loop refuses
      // those it cannot iterate over, and uses an array's own iterator.
      if (
        !(tap instanceof DirectSyncWritableTap) ||
        !Array.isArray(value) ||
        value[Symbol.iterator] !== arrayIterator ||
        !this.#writeItems(tap, value, count, this.#writeItemUnchecked)
      ) {
        for (const element of value) {
          this.#itemsType.writeSyncUnchecked(tap, element);
        }
      }
    }
    // Terminal 0 marker always fits in an int
    tap.writeInt(0);
  }

  /**
   * Writes the items in one go, if they are of a type that allows it.
   * @param count The number of items, as written in front of them.
   * @param writeOther Writes an item that is not of that type, or throws.
   * @returns Whether it did.
   */
  #writeItems(
    tap: DirectSyncWritableTap,
    items: T[],
    count: number,
    writeOther: (tap: DirectSyncWritableTap, item: unknown) => void,
  ): boolean {
    switch (this.#getBulkKind()) {
      case "int":
        tap.writeIntItems(items, count, writeOther);
        return true;
      case "float":
        tap.writeFloatItems(items, count, writeOther);
        return true;
      case "double":
        tap.writeDoubleItems(items, count, writeOther);
        return true;
      case "boolean":
        tap.writeBooleanItems(items, count, writeOther);
        return true;
      default:
        // Strings and longs take most of their time to convert.
        return false;
    }
  }

  /**
   * Overrides the base skip method to skip over an array in the tap.
   * @param tap The tap to skip from.
   */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    const itemSize = this.#getItemSize();
    // Skip blocks until terminator.
    while (true) {
      const rawCount = await tap.readLong();
      if (rawCount === 0n) {
        break;
      }
      let count = bigIntToSafeNumber(rawCount, "Array block length");
      if (count < 0) {
        // Negative block count indicates that the next long is the total byte
        // length for the block. Taking the absolute value yields the element
        // count while the size lets us skip the entire block efficiently.
        count = -count;
        // Skipped whole, so items that take no bytes cost nothing here.
        tap.claimItems?.(count);
        const blockSize = bigIntToSafeNumber(
          await tap.readLong(),
          "Array block size",
        );
        await tap.skipFixed(blockSize);
      } else if (itemSize !== undefined) {
        tap.claimItems?.(count);
        await tap.skipFixed(count * itemSize);
      } else {
        tap.claimItems?.(count, this.#getEmptyValues());
        for (let i = 0; i < count; i++) {
          await this.#itemsType.skip(tap);
        }
      }
    }
  }

  /**
   * Advances the sync tap past the encoded array without decoding elements.
   */
  public override skipSync(tap: SyncReadableTapLike): void {
    const itemSize = this.#getItemSize();
    while (true) {
      const rawCount = tap.readLong();
      if (rawCount === 0n) {
        break;
      }
      let count = bigIntToSafeNumber(rawCount, "Array block length");
      if (count < 0) {
        count = -count;
        // Skipped whole, so items that take no bytes cost nothing here.
        tap.claimItems(count);
        const blockSize = bigIntToSafeNumber(
          tap.readLong(),
          "Array block size",
        );
        tap.skipFixed(blockSize);
      } else if (itemSize !== undefined) {
        tap.claimItems(count);
        tap.skipFixed(count * itemSize);
      } else {
        tap.claimItems(count, this.#getEmptyValues());
        for (let i = 0; i < count; i++) {
          this.#itemsType.skipSync(tap);
        }
      }
    }
  }

  /**
   * Overrides the base read method to deserialize an array.
   * @param tap The tap to read from.
   * @returns The deserialized array.
   */
  public override async read(tap: ReadableTapLike): Promise<T[]> {
    const result: T[] = [];
    await readArrayInto(
      tap,
      async (innerTap) => await this.#itemsType.read(innerTap),
      (value) => {
        result.push(value);
      },
      this.#getEmptyValues(),
    );
    return result;
  }

  /**
   * Deserializes an array from a sync tap.
   * @param tap The tap to read from.
   * @returns The deserialized array.
   */
  public override readSync(tap: SyncReadableTapLike): T[] {
    const bulkKind = this.#getBulkKind();
    if (
      bulkKind !== null &&
      typeof (tap as DirectSyncReadableTap).readIntArrayInto === "function"
    ) {
      return this.#readSyncBulk(tap as DirectSyncReadableTap, bulkKind);
    }

    const recordBlockReader = this.#getRecordBlockReader();
    if (recordBlockReader) {
      // Nothing may come between these calls. Each one takes stack at every level
      // of a recursive type, and damaged data can have a level in each byte: with
      // two calls more, 1,600 levels were too many before V8 optimised the code.
      return readItemsSync(
        tap,
        this.#getEmptyValues(),
        recordBlockReader,
      ) as T[];
    }

    const itemsType = this.#itemsType;
    return readItemsSync<T, SyncReadableTapLike>(
      tap,
      this.#getEmptyValues(),
      (tap, items, start, count) => {
        for (let i = start; i < start + count; i++) {
          items[i] = itemsType.readSync(tap);
        }
      },
    );
  }

  #getRecordBlockReader(): CompiledSyncRecordBlockReader | null {
    if (this.#recordBlockReader === undefined) {
      const provider = this.#itemsType as
        & Type<T>
        & Partial<CompiledSyncRecordBlockReaderProvider>;
      const getBlockReader = provider[compiledSyncRecordBlockReader];
      this.#recordBlockReader = typeof getBlockReader === "function"
        ? getBlockReader.call(provider)
        : null;
    }
    return this.#recordBlockReader;
  }

  #readSyncBulk(tap: DirectSyncReadableTap, kind: BulkArrayKind): T[] {
    return readItemsSync<unknown, DirectSyncReadableTap>(tap, 0, (
      tap,
      items,
      start,
      count,
    ) => {
      switch (kind) {
        case "int":
          tap.readIntArrayInto(items as number[], start, count);
          break;
        case "long":
          tap.readLongArrayInto(items as bigint[], start, count);
          break;
        case "float":
          tap.readFloatArrayInto(items as number[], start, count);
          break;
        case "double":
          tap.readDoubleArrayInto(items as number[], start, count);
          break;
        case "boolean":
          tap.readBooleanArrayInto(items as boolean[], start, count);
          break;
        case "string":
          tap.readStringArrayInto(items as string[], start, count);
          break;
      }
    }) as T[];
  }

  /**
   * Overrides the base cloneFromValue method to clone an array.
   * @param value The value to clone.
   * @returns The cloned array.
   */
  public override cloneFromValue(value: unknown): T[] {
    if (!Array.isArray(value)) {
      throw new Error("Cannot clone non-array value.");
    }
    return value.map((element) => this.#itemsType.cloneFromValue(element));
  }

  /**
   * Encodes an array value as a JSON array, item by item.
   */
  public override defaultToJSON(value: T[]): JSONType {
    return value.map((item) => this.#itemsType.defaultToJSON(item));
  }

  /**
   * Reads an array default item by item.
   */
  public override defaultFromJSON(value: unknown): unknown {
    if (!Array.isArray(value)) {
      return value;
    }
    return value.map((item) => this.#itemsType.defaultFromJSON(item));
  }

  /**
   * Overrides the base compare method to compare two arrays.
   * @param val1 The first array.
   * @param val2 The second array.
   * @returns Negative if val1 < val2, 0 if equal, positive if val1 > val2.
   */
  public override compare(val1: T[], val2: T[]): number {
    const len = Math.min(val1.length, val2.length);
    for (let i = 0; i < len; i++) {
      const comparison = this.#itemsType.compare(val1[i], val2[i]);
      if (comparison !== 0) {
        return comparison;
      }
    }
    if (val1.length === val2.length) {
      return 0;
    }
    return val1.length < val2.length ? -1 : 1;
  }

  /**
   * Overrides the base random method to generate a random array.
   * @returns A randomly generated array.
   */
  public override random(): T[] {
    // There should be at least one element.
    const length = Math.ceil(Math.random() * 10);
    const result: T[] = [];
    for (let i = 0; i < length; i++) {
      result.push(this.#itemsType.random());
    }
    return result;
  }

  /**
   * Returns the JSON schema representation of this array type.
   */
  public override toJSON(): JSONType {
    return this.schemaJSON(new SchemaJSONScope());
  }

  /**
   * Returns the array's JSON schema within an enclosing schema, passing
   * `scope` on to the items type.
   * @internal Called by types on their children; use `toJSON()` instead.
   */
  public override schemaJSON(scope: SchemaJSONScope): JSONType {
    return {
      type: "array",
      items: this.#itemsType.schemaJSON(scope),
    };
  }

  /**
   * Compares two serialized arrays for ordering.
   * @param tap1 The first tap to compare.
   * @param tap2 The second tap to compare.
   * @returns A negative number if tap1 < tap2, zero if equal, positive if tap1 > tap2.
   */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    let n1 = await this.#readArraySize(tap1);
    let n2 = await this.#readArraySize(tap2);
    let compared = 0;
    let f: number;
    while (n1 !== 0n && n2 !== 0n) {
      f = await this.#itemsType.match(tap1, tap2);
      if (f !== 0) {
        return f;
      }
      // Fields that are ignored are skipped, and a tap can skip past the end of
      // the data. After that, reading the next count throws, as in readItemsSync.
      const isCheck = ++compared % MAX_PREALLOCATED_ITEMS === 0;
      if (n1 > 0n) {
        n1--;
      }
      if (n1 === 0n || (isCheck && !(await tap1.isValid()))) {
        n1 = await this.#readArraySize(tap1);
      }
      if (n2 > 0n) {
        n2--;
      }
      if (n2 === 0n || (isCheck && !(await tap2.isValid()))) {
        n2 = await this.#readArraySize(tap2);
      }
    }
    if (n1 === n2) {
      return 0;
    }
    if (n1 < n2) {
      return -1;
    }
    return 1;
  }

  /**
   * Compares two sync taps that encode arrays for ordering.
   */
  public override matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    let n1 = this.#readArraySizeSync(tap1);
    let n2 = this.#readArraySizeSync(tap2);
    let compared = 0;
    while (n1 !== 0n && n2 !== 0n) {
      const f = this.#itemsType.matchSync(tap1, tap2);
      if (f !== 0) {
        return f;
      }
      // As in match.
      const isCheck = ++compared % MAX_PREALLOCATED_ITEMS === 0;
      if (n1 > 0n) {
        n1--;
      }
      if (n1 === 0n || (isCheck && !tap1.isValid())) {
        n1 = this.#readArraySizeSync(tap1);
      }
      if (n2 > 0n) {
        n2--;
      }
      if (n2 === 0n || (isCheck && !tap2.isValid())) {
        n2 = this.#readArraySizeSync(tap2);
      }
    }
    if (n1 === n2) {
      return 0;
    }
    if (n1 < n2) {
      return -1;
    }
    return 1;
  }

  async #readArraySize(tap: ReadableTapLike): Promise<bigint> {
    let n = await tap.readLong();
    if (n < 0n) {
      n = -n;
      await tap.skipLong(); // skip size
    }
    tap.claimItems?.(Number(n), this.#getEmptyValues());
    return n;
  }

  /**
   * Reads the next block header synchronously, respecting size-prefixed markers.
   */
  #readArraySizeSync(tap: SyncReadableTapLike): bigint {
    let n = tap.readLong();
    if (n < 0n) {
      n = -n;
      tap.skipLong();
    }
    tap.claimItems(Number(n), this.#getEmptyValues());
    return n;
  }

  /**
   * Creates a resolver for schema evolution between array types.
   * @param writerType The writer's array type.
   * @param resolvers The resolvers made so far, when this is part of another one.
   * @returns A resolver for reading data written with the writer type.
   */
  public override createResolver(
    writerType: Type,
    resolvers?: RecordResolverCache,
  ): Resolver {
    if (!(writerType instanceof ArrayType)) {
      return super.createResolver(writerType, resolvers);
    }

    const itemResolver = this.#itemsType.createResolver(
      writerType.getItemsType(),
      resolvers,
    ) as Resolver<T>;

    return new ArrayResolver<T>(
      this,
      itemResolver,
      writerType.getItemsType(),
    );
  }
}

class ArrayResolver<T> extends Resolver<T[]> {
  #itemResolver: Resolver<T>;
  #writerItemsType: Type;
  /** How many values each item makes out of no bytes. Made when first used. */
  #emptyValues?: number;

  constructor(
    reader: ArrayType<T>,
    itemResolver: Resolver<T>,
    writerItemsType: Type,
  ) {
    super(reader);
    this.#itemResolver = itemResolver;
    this.#writerItemsType = writerItemsType;
  }

  #getEmptyValues(): number {
    return this.#emptyValues ??= countResolvedEmptyValues(
      this.#writerItemsType,
      this.#itemResolver,
    );
  }

  public override async read(tap: ReadableTapLike): Promise<T[]> {
    const result: T[] = [];
    // Reuse the generic array-block reader so we respect negative block counts
    // (size-prefixed blocks) just like the base implementation.
    await readArrayInto(
      tap,
      async (innerTap) => await this.#itemResolver.read(innerTap),
      (value) => {
        result.push(value);
      },
      this.#getEmptyValues(),
    );
    return result;
  }

  public override readSync(tap: SyncReadableTapLike): T[] {
    const itemResolver = this.#itemResolver;
    return readItemsSync<T, SyncReadableTapLike>(
      tap,
      this.#getEmptyValues(),
      (tap, items, start, count) => {
        for (let i = start; i < start + count; i++) {
          items[i] = itemResolver.readSync(tap);
        }
      },
    );
  }
}
