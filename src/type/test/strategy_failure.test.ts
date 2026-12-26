import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  CompiledReaderStrategy,
  type RecordReaderStrategy,
} from "../../schemas/complex/record_reader_strategy.ts";
import {
  CompiledWriterStrategy,
  type RecordWriterStrategy,
} from "../../schemas/complex/record_writer_strategy.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { resolveNames } from "../../schemas/complex/resolve_names.ts";
import { IntType } from "../../schemas/primitive/int_type.ts";
import type { Type } from "../../schemas/type.ts";
import { ReadableTap, WritableTap } from "../../serialization/tap.ts";
import {
  SyncReadableTap,
  SyncWritableTap,
} from "../../serialization/tap_sync.ts";

/** Throws the first time it is called with an int field. */
class FailOnce {
  #failed = false;

  check(fieldType: Type): void {
    if (fieldType instanceof IntType && !this.#failed) {
      this.#failed = true;
      throw new Error("cannot compile");
    }
  }
}

class FlakyWriterStrategy extends CompiledWriterStrategy {
  #async = new FailOnce();
  #sync = new FailOnce();

  override compileFieldWriter(
    ...args: Parameters<CompiledWriterStrategy["compileFieldWriter"]>
  ) {
    this.#async.check(args[0]);
    return super.compileFieldWriter(...args);
  }

  override compileSyncFieldWriter(
    ...args: Parameters<CompiledWriterStrategy["compileSyncFieldWriter"]>
  ) {
    this.#sync.check(args[0]);
    return super.compileSyncFieldWriter(...args);
  }
}

class FlakyReaderStrategy extends CompiledReaderStrategy {
  #async = new FailOnce();
  #sync = new FailOnce();

  override compileFieldReader(
    ...args: Parameters<CompiledReaderStrategy["compileFieldReader"]>
  ) {
    this.#async.check(args[0]);
    return super.compileFieldReader(...args);
  }

  override compileSyncFieldReader(
    ...args: Parameters<CompiledReaderStrategy["compileSyncFieldReader"]>
  ) {
    this.#sync.check(args[0]);
    return super.compileSyncFieldReader(...args);
  }
}

class FlakyWriterAssembly extends CompiledWriterStrategy {
  #async = new FailOnce();
  #sync = new FailOnce();

  override assembleRecordWriter(
    ...args: Parameters<CompiledWriterStrategy["assembleRecordWriter"]>
  ) {
    this.#async.check(args[0].fieldTypes[0]!);
    return super.assembleRecordWriter(...args);
  }

  override assembleSyncRecordWriter(
    ...args: Parameters<CompiledWriterStrategy["assembleSyncRecordWriter"]>
  ) {
    this.#sync.check(args[0].fieldTypes[0]!);
    return super.assembleSyncRecordWriter(...args);
  }
}

class FlakyReaderAssembly extends CompiledReaderStrategy {
  #async = new FailOnce();
  #sync = new FailOnce();

  override assembleRecordReader(
    ...args: Parameters<CompiledReaderStrategy["assembleRecordReader"]>
  ) {
    this.#async.check(args[0].fieldTypes[0]!);
    return super.assembleRecordReader(...args);
  }

  override assembleSyncRecordReader(
    ...args: Parameters<CompiledReaderStrategy["assembleSyncRecordReader"]>
  ) {
    this.#sync.check(args[0].fieldTypes[0]!);
    return super.assembleSyncRecordReader(...args);
  }
}

/** Only a record's own parameters can set its reader strategy. */
function createRow(
  readerStrategy: RecordReaderStrategy,
  writerStrategy: RecordWriterStrategy,
): RecordType {
  return new RecordType({
    ...resolveNames({ name: "Row" }),
    fields: [{ name: "n", type: new IntType() }],
    readerStrategy,
    writerStrategy,
  });
}

const VALUE = { n: 1 };
/** VALUE as bytes: zig-zag encoding doubles the 1. */
const BYTES = new Uint8Array([2]);

/** Tests a record whose strategies fail once for each kind of read and write. */
function testFailingOnce(createFlakyType: () => RecordType): void {
  it("can be used again for sync writes", () => {
    const type = createFlakyType();
    const buffer = new ArrayBuffer(BYTES.length);
    assertThrows(
      () => type.writeSync(new SyncWritableTap(buffer), VALUE),
      Error,
      "cannot compile",
    );
    type.writeSync(new SyncWritableTap(buffer), VALUE);
    assertEquals(new Uint8Array(buffer), BYTES);
  });

  it("can be used again for async writes", async () => {
    const type = createFlakyType();
    const buffer = new ArrayBuffer(BYTES.length);
    await assertRejects(
      () => type.write(new WritableTap(buffer), VALUE),
      Error,
      "cannot compile",
    );
    await type.write(new WritableTap(buffer), VALUE);
    assertEquals(new Uint8Array(buffer), BYTES);
  });

  it("can be used again for sync reads", () => {
    const type = createFlakyType();
    assertThrows(
      () => type.readSync(new SyncReadableTap(BYTES.slice().buffer)),
      Error,
      "cannot compile",
    );
    assertEquals(
      type.readSync(new SyncReadableTap(BYTES.slice().buffer)),
      VALUE,
    );
  });

  it("can be used again for async reads", async () => {
    const type = createFlakyType();
    await assertRejects(
      () => type.read(new ReadableTap(BYTES.slice().buffer)),
      Error,
      "cannot compile",
    );
    assertEquals(
      await type.read(new ReadableTap(BYTES.slice().buffer)),
      VALUE,
    );
  });
}

describe("a strategy that fails once to compile a field", () => {
  testFailingOnce(() =>
    createRow(new FlakyReaderStrategy(), new FlakyWriterStrategy())
  );
});

describe("a strategy that fails once to put a record together", () => {
  testFailingOnce(() =>
    createRow(new FlakyReaderAssembly(), new FlakyWriterAssembly())
  );
});
