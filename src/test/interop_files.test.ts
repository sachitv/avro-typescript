import { assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../avro_reader.ts";
import { SyncAvroReader } from "../avro_reader_sync.ts";

// Written by Apache's libraries, with `deno task interop:golden`. The values
// are those of packages/interop/golden.ts.
const FOLDER = "test-data/interop/files";

const END = {
  null_: null,
  boolean_: false,
  int_: 0,
  long_: 0n,
  float_: 0,
  double_: 0,
  bytes_: new Uint8Array(),
  string_: "",
  fixed_: new Uint8Array(4),
  enum_: "RED",
  array_: [],
  map_: new Map(),
  union_: null,
  next: null,
};
const VALUES = [
  END,
  {
    null_: null,
    boolean_: true,
    int_: 2147483647,
    long_: 9223372036854775807n,
    float_: 1.5,
    double_: -100,
    bytes_: new Uint8Array([0, 255, 128]),
    string_: "ä€😀",
    fixed_: new Uint8Array([1, 2, 3, 4]),
    enum_: "BLUE",
    array_: [1, -1, 300],
    map_: new Map([["a", 1n], ["ü", -5n]]),
    union_: { string: "text" },
    next: { "interop.Everything": END },
  },
  {
    null_: null,
    boolean_: true,
    int_: -2147483648,
    long_: -9223372036854775808n,
    float_: -Infinity,
    double_: NaN,
    bytes_: new Uint8Array([97]),
    string_: "x".repeat(200),
    fixed_: new Uint8Array(4).fill(255),
    enum_: "GREEN",
    array_: Array.from({ length: 100 }, (_, i) => i),
    map_: new Map([["key", 0n]]),
    union_: { "interop.Four": new Uint8Array([10, 11, 12, 13]) },
    next: null,
  },
];

const readSync = (file: Uint8Array) => [
  ...SyncAvroReader.fromBuffer(file, { wrapUnions: "always" }).iterRecords(),
];
const read = (file: Uint8Array) =>
  Array.fromAsync(
    AvroReader.fromBuffer(file, { wrapUnions: "always" }).iterRecords(),
  );

describe("files of Apache's libraries", () => {
  for (const library of ["java", "cpp", "python"]) {
    for (const codec of ["null", "deflate"]) {
      const file = Deno.readFileSync(`${FOLDER}/${library}-${codec}.avro`);

      it(`reads ${library}, ${codec}, sync`, () => {
        assertEquals(readSync(file), VALUES);
      });

      if (library === "python" && codec === "deflate") {
        // Its blocks end with a part of a checksum. See DeflateDecoder.
        it(`refuses ${library}, ${codec}, async`, async () => {
          await assertRejects(() => read(file), TypeError);
        });
      } else {
        it(`reads ${library}, ${codec}, async`, async () => {
          assertEquals(await read(file), VALUES);
        });
      }
    }
  }
});
