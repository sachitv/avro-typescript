# Avro TypeScript

[![JSR Version](https://img.shields.io/jsr/v/%40sachitv/avro-typescript?style=flat&logo=jsr&logoColor=white&label=)](https://jsr.io/@sachitv/avro-typescript)
[![CI](https://github.com/sachitv/avro-typescript/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/sachitv/avro-typescript/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![codecov](https://codecov.io/gh/sachitv/avro-typescript/branch/main/graph/badge.svg?token=0SWSYMKPT8)](https://codecov.io/gh/sachitv/avro-typescript)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat)](https://opensource.org/licenses/MIT)

`avro-typescript` is an open source implementation of Apache Avro for
TypeScript. It mirrors the Avro specifications from
[Apache Avro](https://avro.apache.org/) and provides tooling around schema
parsing, serialization, and code generation. The project aims to leverage modern
Web APIs with zero runtime dependencies, making it easy to integrate across
multiple JavaScript runtimes.

## Table of Contents

- [Installation](#installation)
- [Examples](#examples)
- [Goals](#goals)
- [Development](#development)
- [Working with Avro Types and Streaming IO](#working-with-avro-types-and-streaming-io)
- [Differences from the Avro Specification](#differences-from-the-avro-specification)
- [Avro Protocol Wire Format Support](#avro-protocol-wire-format-support)

## Installation

This package is distributed via [JSR](https://jsr.io/@sachitv/avro-typescript),
the JavaScript Registry. To use it, you'll need to install it with your
preferred runtime:

### Deno

```sh
deno add jsr:@sachitv/avro-typescript
```

### Node.js / npm

```sh
npx jsr add @sachitv/avro-typescript
```

The npm package needs Node.js 22 or later. In browsers, it needs one that
supports ES2022. For older ones, let your bundler compile it.

### Bun

```sh
bunx jsr add @sachitv/avro-typescript
```

### Runtimes without `new Function`

To read and write faster, the library makes code for each schema while it runs,
with `new Function`. Some runtimes do not allow that, such as Cloudflare Workers
and pages whose Content Security Policy has no `unsafe-eval`. There, the library
notices the first time and uses its ordinary code from then on. The results are
the same.

It also uses its ordinary code for new types once it has made code for several
thousand of them, as Deno never frees such code. Keep a type and use it again
rather than calling `createType` for each message.

To leave this out completely, import `no-codegen` instead. It has the same API,
and none of its modules contain `new Function`:

```typescript
import { createType } from "jsr:@sachitv/avro-typescript/no-codegen";
```

Use it if a security policy should not see even one attempt, or if a check of
your bundle refuses such code. Import the library this way everywhere: once any
module imports the main entry point, code generation is on for all of them.

## Examples

To get started with avro-typescript, check out these example repositories for
different runtimes. Each repository includes examples for both browser and
runtime environments:

- [Deno Example](https://github.com/sachitv/deno-example-avro-typescript)
- [Node.js Example](https://github.com/sachitv/node-example-avro-typescript)
- [Bun Example](https://github.com/sachitv/bun-example-avro-typescript)

## Goals

- Align with the [Avro specification](https://avro.apache.org/) via schema
  parsing, serialization, and file support.
- Offer support for files written in the Avro container format for storage and
  streaming scenarios.
- Explore the Avro protocol specification with experimental tooling for
  RPC-style definitions to ease adoption in service ecosystems.

This package relies on the Deno toolchain for development workflows. Install
Deno by following the instructions at
https://deno.com/manual/getting_started/installation.

## Development

Contributor tooling, dependency details, and VS Code devcontainer instructions
live in [DEVELOP.md](./DEVELOP.md). Follow that guide for formatting, linting,
testing, and coverage commands defined in `deno.jsonc`.

# Working with Avro Types and Streaming IO

This section explains how to construct Avro `Type` objects with `createType` and
how to read and write Avro object container files via the exported reader and
writer helpers, including how to plug in custom readable and writable buffers.

## Constructing Avro Types with `createType`

The `createType` factory turns any valid Avro schema into a `Type` instance that
is consumed throughout the reader and writer layers.

- **Supported inputs**:
  - Primitive names: pass strings like `"int"`, `"string"`, or `"boolean"`.
  - Full schema objects: records, enums, maps, arrays, unions, logical types,
    etc.
  - Recursive namespaces: `createType` handles namespace resolution and registry
    tracking for named types.
  - Nested unions: supply an array of schema-like objects/strings to build
    unions.
  - `Type` instances: it will return the instance unchanged when given one.

- **Options** (`CreateTypeOptions`):
  - `namespace`: override or set the namespace used when resolving named types.
  - `wrapUnions`: whether values of unions are wrapped in the name of their type
    (see [Unions without wrappers](#unions-without-wrappers)).
  - `longEncoding`: whether values of a `long` are bigints or numbers (see
    [`long` values as numbers](#long-values-as-numbers)).
  - `registry`: reuse a shared `Map<string, Type>` to keep named type instances
    in sync (useful for recursive schema graphs or schema evolution).

```typescript
import { createType } from "jsr:@sachitv/avro-typescript";

const schema = {
  type: "record",
  name: "example.Event",
  fields: [
    { name: "id", type: "long" },
    { name: "payload", type: ["null", "string"], default: null },
  ],
};

const type = createType(schema, { namespace: "example" });
```

The returned `Type` can be passed directly to serializers, parsers, or reused in
custom tooling that needs schema-aware decoding/encoding.

### Unions without wrappers

By default, a value of a union is wrapped in an object that names its type, so a
nullable string is `null` or `{ string: "abc" }`. With `wrapUnions: "auto"`, it
is `null` or `"abc"`:

```typescript
const type = createType(["null", "string"], { wrapUnions: "auto" });
type.toSyncBuffer("abc");
```

This only works if JavaScript can tell the types of a union apart by their
values. In `["int", "double"]` both are numbers, so such a union keeps the
wrappers. These types look the same as each other:

- `int`, `float`, `double`, `date`, `time-millis` and `local-timestamp-millis`
- `long` (unless `longEncoding` is `"number"`, which puts it in the first
  group), `decimal`, and the timestamps and times in micros or nanos
- `string`, enums and `uuid`
- `bytes` and `fixed`
- records and `duration`

A type of your own, such as a subclass, could look like any other, so a union
only leaves out the wrappers for it if the other type is `null`.

Without wrappers, a wrapped value such as `{ string: "abc" }` is not valid, as
it could also be a record. If the union has a record with such a field, it is
written as that record, without an error. Only the defaults in a schema can
still be wrapped.

A record that is a `Map`, `Date` or `Uint8Array` with the record's fields added
to it is only valid with wrappers, as it could also be a value of another type.

`wrapUnions: "never"` throws if values of a union cannot be told apart, where
`"auto"` keeps the wrappers. The encoded data is the same in all cases.
`AvroReader`, `AvroWriter` and their synchronous versions accept the option as
well. A reader applies it to the schema of the file and to `readerSchema`,
unless that is a `Type` already.

With `"auto"`, a change of the schema can change what your code gets. When an
enum is added to `["null", "string"]`, for example, the union needs wrappers,
and `"abc"` becomes `{ string: "abc" }`. Use `"never"` to get an error in that
case: from `createType`, or for a union inside a record when the type is first
used, like other mistakes in the fields of a record. When you read files that
others write, give a `readerSchema` and use `"auto"`, so that the values follow
your schema and not that of each file. With `"never"`, a union in the file's own
schema that needs wrappers is an error, even with a `readerSchema`.

### `long` values as numbers

By default, the values of a `long` are bigints, as a JavaScript number is only
exact up to 9,007,199,254,740,991. If yours are smaller than that, which
includes timestamps in milliseconds or microseconds, `longEncoding: "number"` is
faster and works with `JSON.stringify()`:

```typescript
const long = createType("long", { longEncoding: "number" });
long.toSyncBuffer(1_700_000_000_000);
```

Reading or writing a larger `long` throws an error, so a value never changes
without notice. The encoded data is the same. Logical types keep the values that
they have: `timestamp-millis` is still a `Date` and `timestamp-micros` a bigint.
Readers and writers of files accept the option too.

### `timestamp-millis` is a `Date`

A `Date` ends in the year 275760, and begins as long before 1970. Reading a
`timestamp-millis` beyond that throws a `RangeError`. To read such data, use a
plain `long` for that field in your `readerSchema`.

### Missing record fields are written with their default

A record can be written without a field that has a default. The default is then
written in its place, so the data is complete:

```typescript
type.toSyncBuffer({ x: 1 }); // y has the default 9, so this writes x: 1, y: 9
```

A value that the object inherits, such as a getter of its class, counts as
present. The exception is what every object inherits, like `toString`: a field
of that name has to be a property of the object itself.

### The default of a record can leave out fields

A schema can give a default for a field that holds a record. Fields of that
record that have a default of their own can be left out of it:

```json
{
  "name": "position",
  "type": {
    "type": "record",
    "name": "Position",
    "fields": [
      { "name": "x", "type": "int" },
      { "name": "y", "type": "int", "default": 0 }
    ]
  },
  "default": { "x": 1 }
}
```

The default is `{ x: 1, y: 0 }`. The specification does not say if this is
allowed. Avro's Java library accepts it and its C++ library refuses the schema.
This library does what Java does. It writes the whole default, `{"x":1,"y":0}`,
in the schemas of its files, which C++ accepts as well.

### `float` values are rounded to 32 bits

An Avro `float` has 32 bits, but every JavaScript `number` has 64. The library
does not change a number in your own object. It is rounded when it is written,
so what you read back can differ:

```typescript
import { createType } from "jsr:@sachitv/avro-typescript";

const float = createType("float");
const value = 0.1;

console.log(float.fromSyncBuffer(float.toSyncBuffer(value))); // 0.10000000149011612
console.log(value); // still 0.1
```

Every `float` that is read or filled in is a 32-bit value. That is the same as
in Avro's own Java and C++ libraries, whose languages have a 32-bit `float`:

- An `int` or a `long` that is read as a `float` is rounded, so whole numbers
  beyond 16,777,216 can change. The JavaScript libraries `avsc` and `avro-js` do
  not do this.
- A field's default of `0.1` is filled in as `0.10000000149011612`. The schema
  still says `0.1`.
- `compare()` takes two numbers as equal if they are the same `float`.

A number that is too large for 32 bits, such as `1e300`, becomes `Infinity`.

Round a number with `Math.fround()` to get the value that will be read back, or
use a `double` to keep all 64 bits.

`NaN` comes after all other numbers, in a `float` and in a `double`, and is
equal to itself. The specification does not say so, but Java does the same.

### A default of -0

The file writers write a `float` or `double` default of -0 as `-0.0` in the
schema of the file. `JSON.stringify(type.toJSON())` writes it as `0`, so schema
text that you make this way loses the sign.

### Encoding into and decoding from your own bytes

`toSyncBuffer()` and `fromSyncBuffer()` use an `ArrayBuffer` that holds one
value and nothing else. To work with part of a larger one, such as a message
with a header in front of it, use `encodeInto()` and `fromBytes()`:

```typescript
const int = createType("int");
const frame = new Uint8Array(64);
const headerSize = 5;

const length = int.encodeInto(42, frame, headerSize);
int.fromBytes(frame.subarray(headerSize, headerSize + length)); // 42
```

Both take a `Uint8Array`, which a Node.js `Buffer` also is, and throw a
`TypeError` for anything else. `encodeInto()` returns how many bytes it wrote.
It throws a `RangeError` when the value does not fit, and then leaves the array
as it was. `fromBytes()` does not copy the bytes: any `bytes` and `fixed` values
that it returns are views of the array, so copy them with `slice()` if you are
going to reuse it.

### Reading values that were written with another schema

When the writer had a different schema, such as an older version of yours, make
a resolver from both and read with its `fromBytes()`. Keep the resolver, as
making one takes much longer than reading a value:

```typescript
const writer = createType({
  type: "record",
  name: "User",
  fields: [{ name: "id", type: "int" }],
});
const reader = createType({
  type: "record",
  name: "User",
  fields: [
    { name: "id", type: "long" },
    { name: "active", type: "boolean", default: true },
  ],
});

const resolver = reader.createResolver(writer);
const bytes = new Uint8Array(writer.toSyncBuffer({ id: 1 }));
resolver.fromBytes(bytes); // { id: 1n, active: true }
```

It treats the array as the `fromBytes()` of a type does. For files, give
`readerSchema` to the reader instead.

#### Unions with types that can be promoted

In a union of the reader, the first type that matches is used, and by the
[specification](https://avro.apache.org/docs/1.12.0/specification/#schema-resolution)
a type matches those it can be promoted to. So an `int` is read into
`["float", "int"]` as a `float`, although `int` is there as well. That also
holds if both schemas are the same: with `["double", "long"]`, a large `long`
loses its last digits, and with `["string", "bytes"]`, bytes that are not UTF-8
cannot be read.

Put the narrower type first to avoid that. If you cannot change the schema, turn
on `preferSameType`, which uses the writer's own type if it is in the union.
This is not what the specification says, but Avro's libraries for Java, C++ and
C# do it too:

```typescript
import { createType, RecordResolverCache } from "jsr:@sachitv/avro-typescript";

const writer = createType("int");
const reader = createType(["float", "int"]);
const bytes = new Uint8Array(writer.toSyncBuffer(1));

reader.createResolver(writer).fromBytes(bytes); // { float: 1 }
reader.createResolver(
  writer,
  new RecordResolverCache({ preferSameType: true }),
).fromBytes(bytes); // { int: 1 }
```

This is only about reading with another schema. Without one, each value stays in
the branch that it was written with. For files, `preferSameType` is an option of
the reader. It does not apply to RPC.

## Reading Avro Files

`AvroReader` exposes four factory helpers that cater to the most common data
sources. All readers expose the same API for querying the header and iterating
records:

```typescript ignore
import { AvroReader } from "jsr:@sachitv/avro-typescript";

const bytes = new Uint8Array(0);
const options = {};

const reader = AvroReader.fromBuffer(bytes, options);
for await (const record of reader.iterRecords()) {
  // ...
}
await reader.close();
```

### Buffer- or Blob-backed readers

- `AvroReader.fromBuffer(bytes, options)` accepts an `ArrayBuffer` or
  `Uint8Array`. The bytes are read in place, so they must not change while
  reading.
- `AvroReader.fromBlob(blob, options)` loads the blob one chunk at a time
  instead of materializing the entire file.

`SyncAvroReader.fromBuffer(bytes, options)` works the same way.

### Reading over a network

- `AvroReader.fromUrl(url, options)` fetches the URL and reads the response as
  it downloads, holding one block at a time. Closing the reader stops it,
  cancels the download, then runs the caller's `closeHook`. It fully supports
  record- vs. schema-resolution via `options.readerSchema`.
- `AvroReader.fromStream(stream, options)` accepts any
  `ReadableStream<Uint8Array>`. The stream is read forward, holding only the
  current block (plus the rest of the chunk it ends in), so files larger than
  memory can be read. Closing the reader releases its lock on the stream, then
  runs the caller's `closeHook`; it does not cancel the stream.

### Reader options

- `readerSchema`: supply a second schema for schema evolution.
- `ignoreNamespaces`: match named types between the writer's schema and
  `readerSchema` by their unqualified name, as the specification does (default:
  `false`). See
  [Named types are matched by their full name](#named-types-are-matched-by-their-full-name).
- `preferSameType`: in a union of `readerSchema`, use the writer's own type
  before types that it can be promoted to (default: `false`). See
  [Unions with types that can be promoted](#unions-with-types-that-can-be-promoted).
- `decoders`: register custom codec decoders (must not include built-in `"null"`
  or `"deflate"`). `SyncAvroReader` does accept a decoder for `"deflate"`, and
  uses it instead of its own. A decoder is given a view of the input, which it
  must not modify; the view's `buffer` may hold more than the block.
- `chunkSize`: how many bytes to take from the input at a time, for `fromBuffer`
  and `fromBlob`. Defaults to all of the bytes for a buffer, and to 1 MiB for a
  Blob.
- `maxHeaderBytes`: largest header to accept, in bytes (default: 16 MiB).
- `maxBlockBytes`: largest block to accept, in bytes of (possibly compressed)
  data (default: 64 MiB).
- `maxItemsPerRecord`: most array items and map entries to read in one record,
  counted over all its arrays and maps, nested ones included. Must be a positive
  safe integer. There is no limit by default, except on array items that take no
  space in the file, such as nulls and records of nulls. Those can make 10
  million values, or as many as this option when it is higher: a wrong count in
  a tiny file could otherwise use up all memory. Null fields that `readerSchema`
  drops from array items count towards that as well, but an array that it drops
  only counts towards this option, and not towards the 10 million. Records that
  take no space themselves can make as many values, in the whole file, and going
  over that throws an `InvalidBlockError` before any record of that block is
  read. `ReadableTap` and `SyncReadableTap` have the same limit of 10 million,
  for all that is read with one tap. This does not make files from untrusted
  sources safe to read, as a schema can be made to turn little data into very
  many values in other ways. Read such files in a process of their own, with a
  memory limit. Fields that `readerSchema` drops count too, except items nested
  in a dropped block that is stored with its byte size, which is skipped whole.
  Iterating to a record with too many items throws a `RangeError`.
- `closeHook`: run cleanup once the reader is closed. A closed reader returns no
  more records, so finish reading first.
- `fetchInit`: pass custom `RequestInit` when fetching URLs.

### Reader errors

A malformed file header or block throws one of the exported subclasses of
`AvroContainerError`: `InvalidMagicError`, `InvalidHeaderError`,
`InvalidBlockError`, `SyncMismatchError`, `UnsupportedCodecError`, and
`TruncatedFileError` (the file ends partway through its header or a block).
Catch `AvroContainerError` to handle any of them, or a subclass to react to one
kind. Invalid schema JSON throws `InvalidHeaderError` with the `SyntaxError` as
its `cause`; valid JSON that is not a valid Avro schema throws
`InvalidHeaderError` with the original error as its `cause`. A mistake inside a
nested record is only found when that record is first used, and throws a plain
`Error`. A block with a negative count or length, or with data left over after
its last record, throws `InvalidBlockError`.

Problems inside record data keep their own errors: for example,
`ReadBufferError` or `RangeError` for corrupt record data (an out-of-range enum
index throws a plain `Error`), and whatever the decoder throws for corrupt
compressed data.

Iterating a parser (`AvroFileParser` or `SyncAvroFileParser`) again after a
`SyncMismatchError` continues with the next block, skipping the mismatched one.
That relies on the block's length being intact; the parser does not search for
the next marker. The iterator of an `AvroReader` or `SyncAvroReader` does not go
on after an error: its `next()` throws the same error each time.

## Writing Avro Files

`AvroWriter` mirrors the reader helpers. It exposes:

- `AvroWriter.toBuffer(buffer, options)`: accepts any `IWritableBuffer` that
  implements `appendBytes(data)` and `isValid()`.
- `AvroWriter.toStream(stream, options)`: writes to a
  `WritableStream<Uint8Array>`. `close()` closes the stream, or aborts it if not
  everything was written.

`SyncAvroWriter` has the same methods. Its `toStream` takes an `ISyncChunkSink`,
which cannot be aborted: if a write failed, `close()` throws and leaves the sink
open, so close it yourself.

Writer options (`AvroWriterOptions`) allow you to provide:

- `schema`: the writer schema.
- `codec`: `"null"` (default), `"deflate"`, or custom codecs via
  `EncoderRegistry`.
  - `AvroWriter` and `AvroReader` compress and decompress with the web standards
    `CompressionStream` and `DecompressionStream`. Only in Node (from 22.3) do
    they use `node:zlib`, which is faster there. Each block is then compressed
    or decompressed on the calling thread.
  - The streams have no synchronous form, so `SyncAvroWriter` and
    `SyncAvroReader` use `node:zlib`, which Node (from 22.3), Deno and Bun have
    built in. Browsers do not have it: there, use `AvroWriter` and `AvroReader`,
    or pass your own `"deflate"` codec in `encoders` and `decoders`.
  - Known difference in Node: `AvroReader` ignores extra bytes after the
    compressed data of a block there, as `node:zlib` does. In other runtimes it
    refuses them, as the streams do. `SyncAvroReader` always ignores them. Files
    from Apache's Python library have such bytes.
- `metadata`: attach arbitrary metadata key/value pairs to the container file.
  Keys that start with `avro.` are reserved by the Avro specification, and the
  writer refuses them.
- `blockSize`, `syncInterval`: tune when blocks flush.
- `onBlock`: called after each block is written, see
  [Finding blocks again](#finding-blocks-again).

```typescript
import { AvroWriter } from "jsr:@sachitv/avro-typescript";

const stream = new WritableStream();
const schema = { type: "string" };
const record = "test";

const writer = AvroWriter.toStream(stream, {
  schema,
  codec: "deflate",
  metadata: { "application": "example-service" },
});
await writer.append(record);
await writer.flushBlock();
await writer.close();
```

### Finding blocks again

`onBlock` tells you where each block is in the file, so that you can keep an
index and later read only the blocks you need. `AvroWriter` and `SyncAvroWriter`
both have it:

```typescript
import { AvroWriter, type BlockInfo } from "jsr:@sachitv/avro-typescript";

const stream = new WritableStream();
const blocks: BlockInfo[] = [];
const writer = AvroWriter.toStream(stream, {
  schema: "string",
  onBlock: (block) => blocks.push(block),
});
await writer.append("first");
await writer.flushBlock();
await writer.append("second");
await writer.close();
// blocks[1] is { offset, end, count: 1 }, and holds "second".
```

- `offset` and `end` are positions in bytes from the start of the Avro file. The
  `offset` of the first block is the size of the header.
- It is also called for the blocks that `append()` and `close()` write. With
  `AvroWriter`, it has been called by the time the promise of the call resolves.
- If `onBlock` throws, the writer treats that as a failed write and refuses to
  continue. It must not be an async function: `AvroWriter` does not wait for it,
  and does not see its errors.
- `onBlock` can use the writer. Store the block first, as this can write further
  blocks. Records that it appends go into a later block. While the writer is
  closing, `append()` and `flushBlock()` are refused: `SyncAvroWriter` throws,
  and with `AvroWriter` the promise that they return is rejected. Handle that
  rejection, for example with `.catch()`: `close()` does not report it.

## Custom Readables and Writables

- The container readers take bytes, a Blob, a stream, or a URL. To read a file
  from other storage, expose it as a `ReadableStream<Uint8Array>` and pass it to
  `AvroReader.fromStream`; with Deno, that is
  `AvroReader.fromStream(file.readable)`. `SyncAvroReader.fromStream` takes a
  `SyncChunkSource`: extend that class and implement `readNext()` and `close()`.
  - Closing the reader also closes the source.
  - The class provides a lock, which a reader holds until it is closed, so two
    readers cannot share one source. The lock only stops a second Avro reader:
    do not call `readNext()` yourself while a reader has it.
  - If your class already extends another, implement `ISyncLockableChunkSource`
    instead, with your own `lock()`.
  - `AvroFileParser` and `SyncAvroFileParser` take a `ChunkSource` and a
    `SyncChunkSource`. They have no `close()`: call `releaseLock()` to unlock
    the source, and close it yourself.
- `IReadableBuffer`/`IWritableBuffer` are the extension points for reading and
  writing single values through taps with your own buffer implementations.
  `AvroWriter.toBuffer` also accepts an `IWritableBuffer`.
- For streams used with taps, the project provides:
  - `StreamChunkSource`, `StreamChunkSink`: wrap Web Streams.
  - `ChunkSourceBuffer`, `ChunkSinkBuffer`: expose those as an `IReadableBuffer`
    or `IWritableBuffer`.
- Implementing your own bridge typically means:
  1. Implement `read(offset, size)` (and optionally `length()`) for
     `IReadableBuffer`, or `appendBytes`/`isValid` for `IWritableBuffer`.
  2. Pass the implementation to a tap (or to `AvroWriter.toBuffer`).

<!--
Deno.File can't be used in here for some reason.
-->

```typescript ignore
import type { IReadableBuffer } from "jsr:@sachitv/avro-typescript";
import { ReadableTap } from "jsr:@sachitv/avro-typescript";

const file = null as any;

class FileSystemReadableBuffer implements IReadableBuffer {
  constructor(private file: Deno.File) {}

  async read(offset: number, size: number): Promise<Uint8Array | undefined> {
    const buffer = new Uint8Array(size);
    const { bytesRead } = await this.file.read(buffer, { offset });
    if (bytesRead === null || bytesRead === 0) {
      return undefined;
    }
    return buffer.subarray(0, bytesRead);
  }
}

const tap = new ReadableTap(new FileSystemReadableBuffer(file));
```

Use the stream classes above with taps if you want to read from or write to the
Web Streams API, or follow the buffer interfaces above to integrate with custom
storage backends (filesystems, in-memory caches, etc.).

When the data is already in memory, use a `SyncReadableTap` with `readSync`. It
is much faster, as it does not wait for each value. This reads several values
that were written one after another, like the records of a decompressed block:

```typescript
import { SyncReadableTap, type Type } from "jsr:@sachitv/avro-typescript";

function readValues(type: Type, data: Uint8Array, count: number): unknown[] {
  // A tap takes an ArrayBuffer, so this copies the bytes that `data` views.
  const tap = new SyncReadableTap(new Uint8Array(data).buffer);
  return Array.from({ length: count }, () => type.readSync(tap));
}
```

# Differences from the Avro Specification

This library follows the text of the
[Avro specification](https://avro.apache.org/docs/1.12.0/specification/), except
where this section says otherwise.

## Named types are matched by their full name

When data is read with another schema, the specification matches records, enums
and fixed types by their unqualified name, so `a.User` can be read as `b.User`.
This library compares the full name, namespace included, and refuses that. Two
types that only share a short name are often not the same type, and in a union
such as `["b.User", "a.User"]` a value could silently end up in the wrong one.

To read data after a namespace has changed, give the reader's type the old full
name as an alias:

```typescript
import { createType } from "jsr:@sachitv/avro-typescript";

const fields = [{ name: "id", type: "int" }];
const writer = createType({ type: "record", name: "a.User", fields });
const reader = createType({
  type: "record",
  name: "b.User",
  aliases: ["a.User"],
  fields,
});

const resolver = reader.createResolver(writer);
```

To match by the unqualified name as the specification does, turn on
`ignoreNamespaces`. It applies to records, enums and fixed types, at any depth:

```typescript
import {
  AvroReader,
  createType,
  RecordResolverCache,
} from "jsr:@sachitv/avro-typescript";

const fields = [{ name: "id", type: "int" }];
const writer = createType({ type: "record", name: "a.User", fields });
const reader = createType({ type: "record", name: "b.User", fields });

// For values:
const resolver = reader.createResolver(
  writer,
  new RecordResolverCache({ ignoreNamespaces: true }),
);

// For files, with AvroReader or SyncAvroReader:
const bytes = await Deno.readFile("users.avro");
const fileReader = AvroReader.fromBuffer(bytes, {
  readerSchema: { type: "record", name: "b.User", fields },
  ignoreNamespaces: true,
});
```

With the option on, this still differs from the specification:

- Aliases are compared by their unqualified name as well, so `b.User` with the
  alias `c.Person` also reads an `a.Person`. The specification does not say so.
- In a union, a type with the writer's full name, or with that as an alias, is
  used if there is one. The specification takes the first type that matches.
- Otherwise, if several types of the union have the unqualified name, the
  writer's type is refused rather than guessed, such as an `a.User` for
  `["b.User", "c.User"]`. That is also so if only one of them would fit, such as
  a `fixed` of the same size. When the writer's type is itself in a union, only
  reading a value of that type is an error, unless no other type of the writer's
  union can be read either.

The option does not apply to RPC, which always compares full names.

## Keys of a logical type on a `fixed` in a union

In a union, a decimal, UUID or duration on a `fixed` has the full name of the
`fixed` as its key, such as `{ "shop.Price": 5n }`, as the specification says
and as Avro's Java and C++ libraries do. This library goes further than those in
two cases:

- In values and defaults that you pass in, the key `fixed` is still accepted if
  only one branch can be meant, as earlier versions of this library used it.
  Values that are read have the full name, except in the next case.
- A `fixed` may itself be named `map` or `array`. The specification permits such
  names: they are "always unambiguous for binary serialization". If the union
  also has a map or an array, both would have the same key, so the logical type
  on the `fixed` has the key `fixed` there. Avro's Java and C++ libraries refuse
  such a union, so give the `fixed` a namespace, such as `shop.map`, in files
  that they have to read.

  The same goes for a logical type of your own on a record or an enum with such
  a name: next to a map or an array, its key is `record` or `enum`.

## UUIDs of every version

The specification names RFC 4122 for the `uuid` logical type, which only has the
versions 1 to 5. [RFC 9562](https://www.rfc-editor.org/rfc/rfc9562) replaces it,
with newer ones such as version 7. This library accepts any version and variant.

A `uuid` on a `string` keeps upper and lower case as you write it. On a `fixed`,
it is always read in lower case, as its 16 bytes do not have the case.

# Avro Protocol Wire Format Support

The TypeScript runtime exposes utilities for composing and parsing Avro RPC
messages as described in the
[1.12.0 specification](https://avro.apache.org/docs/1.12.0/specification/#protocol-wire-format).
This section first summarizes how protocols are defined in the specification and
then demonstrates how to use them.

## Index

1. [Protocols in the Avro Specification](#protocols-in-the-avro-specification)
   1. [Protocol declaration](#protocol-declaration)
   2. [Messages and errors](#messages-and-errors)
   3. [Handshakes and transport modes](#handshakes-and-transport-modes)
   4. [Call format](#call-format)
   5. [Message framing](#message-framing)
2. [Using the TypeScript RPC API](#using-the-typescript-rpc-api)
   1. [Handshake helpers](#handshake-helpers)
   2. [Call requests](#call-requests)
   3. [Call responses](#call-responses)
   4. [Message framing](#message-framing-1)
   5. [EventTarget-based Protocol API](#eventtarget-based-protocol-api)

## Protocols in the Avro Specification

### Protocol declaration

> Avro protocols describe RPC interfaces. Like schemas, they are defined with
> JSON text.
>
> A protocol is a JSON object with the following attributes:
>
> - _protocol_, a string, the name of the protocol (required);
> - _namespace_, an optional string that qualifies the name (optional);
> - _doc_, an optional string describing this protocol;
> - _types_, an optional list of definitions of named types (records, enums,
>   fixed and errors).
> - _messages_, an optional JSON object whose keys are message names and whose
>   values are objects whose attributes are described below. No two messages may
>   have the same name.
>
> The name and namespace qualification rules defined for schema objects apply to
> protocols as well.
>
> —
> [Avro Specification § Protocol Declaration](https://avro.apache.org/docs/1.12.0/specification/#protocol-declaration)

Every `Protocol` instance created by the TypeScript runtime therefore mirrors
the JSON declaration above: it advertises a name and namespace, optionally
includes doc strings, manages named types, and stores the compiled request and
response types for each message in the protocol.

### Messages and errors

> A message has attributes:
>
> - a _doc_, an optional description of the message,
> - a _request_, a list of named, typed parameter schemas (this has the same
>   form as the fields of a record declaration);
> - a _response_ schema;
> - an optional union of declared error schemas. The effective union has
>   "string" prepended to the declared union, to permit transmission of
>   undeclared "system" errors.
> - an optional one-way boolean parameter.
>
> The one-way parameter may only be true when the response type is `"null"` and
> no errors are listed.
>
> —
> [Avro Specification § Messages](https://avro.apache.org/docs/1.12.0/specification/#messages)

Messages are simply records describing both directions of an RPC. The TypeScript
implementation enforces these constraints (for example, automatically prepending
`"string"` to the declared error union and verifying that one-way messages
return `null` and declare no errors).

### Handshakes and transport modes

> The purpose of the handshake is to ensure that the client and the server have
> each other's protocol definition, so that the client can correctly deserialize
> responses, and the server can correctly deserialize requests. ... With a
> stateless transport, all requests and responses are prefixed by handshakes.
> With a stateful transport, handshakes are only attached to requests and
> responses until a successful handshake response has been returned over a
> connection.
>
> —
> [Avro Specification § Handshake](https://avro.apache.org/docs/1.12.0/specification/#handshake)

The handshake uses the `HandshakeRequest` and `HandshakeResponse` records to
exchange MD5 hashes of protocol definitions and optionally transmit the full
protocol string. Stateless transports prepend a handshake to every call, while
stateful transports amortize the handshake across a long-lived connection.

### Call format

> A _call_ consists of a request message paired with its resulting response or
> error message. Requests and responses contain extensible metadata, and both
> kinds of messages are framed as described above. The format of a call request
> is:
>
> - request metadata, a map with values of type bytes
> - the message name, an Avro string, followed by
> - the message parameters. Parameters are serialized according to the message's
>   request declaration.
>
> When a message is declared one-way and a stateful connection has been
> established by a successful handshake response, no response data is sent.
> Otherwise the format of the call response is:
>
> - response metadata, a map with values of type bytes
> - a one-byte error flag boolean, followed by either the success payload or the
>   error union payload.
>
> —
> [Avro Specification § Call Format](https://avro.apache.org/docs/1.12.0/specification/#call-format)

Metadata maps are always serialized as Avro maps of byte arrays and may be
empty. Both request and response payloads strictly follow the schemas declared
in the protocol so that resolvers can reconcile schema differences when either
side upgrades.

```mermaid
flowchart TB
    subgraph Call Request
        direction TB
        QH["Optional HandshakeRequest"]
        QM["Metadata map<string, bytes>"]
        QN["Message name (string)"]
        QP["Request payload"]
    end
    subgraph Call Response
        direction TB
        RH["Optional HandshakeResponse"]
        RM["Metadata map<string, bytes>"]
        RF["Error flag"]
        RR["Response payload"]
        RE["Error union payload"]
    end
    QH --> QM --> QN --> QP
    RH --> RM --> RF
    RF -->|false| RR
    RF -->|true| RE
```

### Message framing

> Avro messages are _framed_ as a list of buffers. ... The format of framed
> message data is a series of buffers with four-byte, big-endian lengths,
> followed by a zero-length buffer terminator. Framing is transparent to request
> and response message formats.
>
> —
> [Avro Specification § Message Framing](https://avro.apache.org/docs/1.12.0/specification/#message-framing)

Framing allows large binary payloads to be chunked efficiently, and the
TypeScript helpers below offer high-level functions for both chunking and
reassembling frames.

```mermaid
flowchart TB
    subgraph Layering
        direction TB
        L1["Handshake + Call (request/response)"]
        L2["Framing (chunks with 4-byte length prefixes)"]
        L3["Transport (HTTP, WebSocket, etc.)"]
    end
    L1 --> L2 --> L3
```

## Using the TypeScript RPC API

The helpers below work with single handshakes, call requests, call responses,
and framed messages. To call or serve a protocol you do not need them: see the
[Protocol API](#eventtarget-based-protocol-api).

### Handshake helpers

Use `encodeHandshakeRequest` / `decodeHandshakeRequest` and
`encodeHandshakeResponse` / `decodeHandshakeResponse` to work with the
`HandshakeRequest` and `HandshakeResponse` records. The helpers accept friendly
TypeScript objects (plain strings and `Map<string, Uint8Array>` for metadata)
while emitting and consuming the union-wrapped Avro representation.

```typescript
import {
  decodeHandshakeRequest,
  decodeHandshakeResponse,
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  Protocol,
} from "jsr:@sachitv/avro-typescript";

const protocol = Protocol.create({ protocol: "Ping" });

// Client
const request = await encodeHandshakeRequest({
  clientHash: protocol.getHashBytes(),
  clientProtocol: null,
  serverHash: protocol.getHashBytes(),
  meta: new Map([["trace-id", new Uint8Array([1])]]),
});

// Server
const { serverHash, meta } = await decodeHandshakeRequest(request);
console.log(serverHash, meta?.get("trace-id"));
const response = await encodeHandshakeResponse({ match: "BOTH" });

// Client
const { match } = await decodeHandshakeResponse(response);
console.log(match); // BOTH
```

```mermaid
sequenceDiagram
    participant Client
    participant Server
    Client->>Server: HandshakeRequest(clientHash, clientProtocol?, serverHash, meta?)
    alt match == NONE
        Server-->>Client: HandshakeResponse(match=NONE, serverProtocol?, serverHash?, meta?)
        Client->>Server: HandshakeRequest(clientProtocol included)
    else match == CLIENT or BOTH
        Server-->>Client: HandshakeResponse(match, serverProtocol?, serverHash?, meta?)
        Note over Client,Server: Response payload follows immediately
    end
```

The helpers enforce 16-byte MD5 hashes for the hash fields and defensively clone
byte arrays and metadata maps to avoid accidental shared references across call
sites.

### Call requests

`encodeCallRequest` serializes handshake data (when provided), request metadata,
the message name, and the request body encoded through the supplied Avro
`Type<T>`. The counterpart `decodeCallRequest` reads the same sequence and
returns structured data that matches the original inputs. When the request type
is not known ahead of time, use `decodeCallRequestEnvelope` to read just the
handshake, metadata, and message name while leaving a `ReadableTap` positioned
at the payload for later decoding.

```typescript
import {
  createType,
  decodeCallRequestEnvelope,
  encodeCallRequest,
} from "jsr:@sachitv/avro-typescript";

const requestType = createType({
  type: "record",
  name: "PingRequest",
  fields: [{ name: "id", type: "long" }],
});

const encoded = await encodeCallRequest({
  metadata: { correlation: new Uint8Array([1]) },
  messageName: "ping",
  request: { id: 42n },
  requestType,
});

const envelope = await decodeCallRequestEnvelope(encoded, {
  expectHandshake: false,
});
console.log(envelope.messageName); // ping
console.log(await requestType.read(envelope.bodyTap)); // { id: 42n }
```

```mermaid
flowchart TB
    subgraph Request Frame
        H["Optional HandshakeRequest"]
        M["Metadata map<string, bytes>"]
        N["Message name (string)"]
        P["Message parameters encoded with request type"]
    end
    H --> M --> N --> P
```

Call metadata is always encoded as a map of byte values; omit the field or pass
an empty iterable to send the zero-length map described by the specification.

#### RPC sequences

The specification permits both bidirectional (request/response) and one-way
messages. The diagrams below illustrate the full sequence of events for each
mode over a stateless transport (handshakes precede every request). A
[connection that stays open](#connections-that-stay-open) has one handshake
before the first request.

##### Bidirectional RPC

```mermaid
sequenceDiagram
    participant Client
    participant Server
    Client->>Server: HandshakeRequest
    Server-->>Client: HandshakeResponse (match=BOTH/CLIENT)
    Client->>Server: Call request (metadata + message + payload)
    Server-->>Client: Call response (metadata + flag + payload)
    Client-->>Client: Process response via resolver cache
```

##### Unidirectional RPC

```mermaid
sequenceDiagram
    participant Client
    participant Server
    Client->>Server: HandshakeRequest
    Server-->>Client: HandshakeResponse (match=BOTH)
    Client->>Server: One-way call request (metadata + payload)
    Note over Client,Server: No response when schema is "null" and no errors.
```

### Call responses

For responses, `encodeCallResponse` and `decodeCallResponse` follow the layout
of response metadata, the one-byte error flag, and either the response payload
or the error union. The helpers make no assumptions about message semantics and
simply rely on the provided `Type` instances for serialization. To inspect
metadata or determine whether a payload represents an error before choosing the
appropriate schema, call `decodeCallResponseEnvelope` to obtain a `ReadableTap`
anchored at the payload bytes.

```typescript
import {
  createType,
  decodeCallResponseEnvelope,
  encodeCallResponse,
} from "jsr:@sachitv/avro-typescript";

const responseType = createType("string");
const errorType = createType(["string"]);

const encoded = await encodeCallResponse({
  metadata: new Map([["attempt", new Uint8Array([1])]]),
  isError: false,
  payload: "pong",
  responseType,
  errorType,
});

const envelope = await decodeCallResponseEnvelope(encoded, {
  expectHandshake: false,
});
const type = envelope.isError ? errorType : responseType;
console.log(await type.read(envelope.bodyTap)); // pong
```

```mermaid
flowchart LR
    subgraph Response Frame
        direction TB
        H2["Optional HandshakeResponse"]
        M2["Metadata map<string, bytes>"]
        F["Error flag (boolean)"]
        R["Response payload"]
        E["Error payload"]
    end
    H2 --> M2 --> F
    F -->|false| R
    F -->|true| E
```

When a response carries `isError = true`, the payload is decoded using the
provided error union type; otherwise the response type is applied. Both
functions accept an `expectHandshake` flag. Set it to `true` for a stateless
transport, where a handshake precedes every message, and to `false` where there
is none. Without it, that is guessed from the data, which can be wrong.

### Message framing

Every request or response must be broken into one or more framed segments before
being sent over the wire. `frameMessage` applies the Avro framing rules by
chunking arbitrary payloads into a series of 4-byte big-endian lengths followed
by each chunk's bytes and a terminating zero-length frame. The helper accepts an
optional `frameSize` that controls the maximum chunk size, defaulting to 8 KiB
to mirror the JavaScript runtime's behavior.

Decoding is symmetric. `decodeFramedMessage` reads one message, and also returns
the offset where the next one begins. The buffer has to contain the whole
message.

```typescript
import {
  decodeFramedMessage,
  frameMessage,
} from "jsr:@sachitv/avro-typescript";

const message = new Uint8Array(10_000).fill(7);
const framed = frameMessage(message, { frameSize: 4096 });

const { payload, nextOffset } = decodeFramedMessage(framed);
console.log(payload.length); // 10000
console.log(nextOffset === framed.length); // true
```

```mermaid
flowchart TB
    subgraph Framed Message
        direction TB
        F1["Frame header (4-byte length)"]
        P1["Payload chunk (<= frameSize bytes)"]
        F2["Frame header"]
        P2["Next chunk"]
        Z["Terminator header (0)"]
    end
    F1 --> P1 --> F2 --> P2 --> Z
```

### EventTarget-based Protocol API

The package builds on the primitives above to offer an EventTarget-driven RPC
layer similar to the classic JavaScript implementation.

#### Defining a protocol

```typescript
import { Protocol, RpcError } from "jsr:@sachitv/avro-typescript";

const catalog = Protocol.create({
  protocol: "Catalog",
  namespace: "org.example",
  messages: {
    lookup: {
      request: [{ name: "sku", type: "string" }],
      response: {
        type: "record",
        name: "Product",
        fields: [
          { name: "sku", type: "string" },
          { name: "name", type: "string" },
        ],
      },
      errors: [{
        type: "error",
        name: "NotFound",
        fields: [{ name: "sku", type: "string" }],
      }],
    },
  },
});

catalog.on("lookup", async (req: any) => {
  if (req.sku !== "ABC-123") {
    throw new RpcError("org.example.NotFound", { sku: req.sku });
  }
  return { sku: "ABC-123", name: "Sample item" };
});
```

`Protocol.create` takes the options of `createType` as its second argument, and
they apply to everything in the protocol. For example, with
`{ wrapUnions: "auto", longEncoding: "number" }` handlers get, and callers can
pass, plain values for unions and numbers for longs. Client and server can
choose different options. The union of a message's errors is the exception: it
is always wrapped, so that it is clear which error it is. Types that are already
in a `registry` that you pass keep their own options.

#### Registering message handlers

```typescript
import { Protocol, RpcError } from "jsr:@sachitv/avro-typescript";

const catalog = Protocol.create({
  protocol: "Catalog",
  namespace: "org.example",
  messages: {
    lookup: {
      request: [{ name: "sku", type: "string" }],
      response: {
        type: "record",
        name: "Product",
        fields: [
          { name: "sku", type: "string" },
          { name: "name", type: "string" },
        ],
      },
      errors: [{
        type: "error",
        name: "NotFound",
        fields: [{ name: "sku", type: "string" }],
      }],
    },
  },
});

catalog.on("lookup", async (req: any) => {
  if (req.sku !== "ABC-123") {
    throw new RpcError("org.example.NotFound", { sku: req.sku });
  }
  return { sku: "ABC-123", name: "Sample item" };
});
```

#### Errors

A handler throws an `RpcError` to fail with an error that the message declares.
It takes the full name of the error's type, and its value. Every message can
also fail with a string: `throw new RpcError("string", "sold out")`.

A value in a wrapper does the same: `{ "org.example.NotFound": { sku } }`, or
`{ string: "sold out" }`. The client always gets these errors, if it waits for a
response.

Of anything else that a handler throws, the client only learns that there was an
`internal error`, as the message can contain something that the client must not
see. The `error` event of the listener, or `onError` of `createFetchHandler`,
has the original. For a request or a response that does not fit its schema, a
message that the server does not have, or a call that takes too long, the client
gets a fixed text that says so, without the details.

To get the details on the client while you work on a server, set `environment`:

```typescript ignore
const handler = createFetchHandler(catalog, {
  environment: Deno.env.get("NODE_ENV") === "development"
    ? "development"
    : "production", // The default
  onError: (error) => console.error("RPC error", error),
});
```

`createListener` has the same option. The library never reads the environment
variables itself.

On the client, `emit` throws an `RpcError` for each of these errors:

```typescript ignore
try {
  await catalog.emit("lookup", { sku: "unknown" }, emitter);
} catch (error) {
  if (error instanceof RpcError && error.type === "org.example.NotFound") {
    console.log("There is no", (error.data as { sku: string }).sku);
  } else {
    // An RpcError with the type "string", or a problem with the connection or
    // the data, which is another kind of error.
    throw error;
  }
}
```

#### Serving over HTTP

`createFetchHandler` makes a function that takes a `Request` and returns a
`Response`, which is what most runtimes expect:

```typescript ignore
import { createFetchHandler } from "jsr:@sachitv/avro-typescript";

const handler = createFetchHandler(catalog, {
  onError: (error) => console.error("RPC error", error),
});

// Deno
Deno.serve(handler);

// Bun
Bun.serve({ port: 3000, fetch: handler });

// Cloudflare Workers
export default { fetch: handler };

// Service workers
addEventListener("fetch", (event) => event.respondWith(handler(event.request)));
```

It does not check who sends a request. Wrap it in a function of your own for
that, and for anything else that the server does:

```typescript ignore
Deno.serve((request) => {
  if (request.headers.get("authorization") !== expected) {
    return new Response("Unauthorized", { status: 401 });
  }
  return handler(request);
});
```

All Avro responses have the status 200, including errors. Other than that it
responds with 405 if the method is not `POST`, 415 if the content type is not
`avro/binary`, and 400 if it cannot read the request.

For another transport, `Protocol#createListener` takes a pair of streams. It
reads one framed request, writes one framed response, and closes.

#### Calling over HTTP

```typescript ignore
import { createFetchTransport } from "jsr:@sachitv/avro-typescript";

const emitter = catalog.createEmitter(
  createFetchTransport("https://example.com/rpc", {
    headers: { authorization: token },
  }),
);

const product = await catalog.emit("lookup", { sku: "ABC-123" }, emitter);
```

`createFetchTransport` accepts custom HTTP methods, headers, and `RequestInit`
overrides (defaulting to `POST` with `content-type: avro/binary`). A call fails
if the status of the response is not OK.

Both ends work with other implementations. The tests include calls that were
recorded with Apache's for Python, as client and as server.

#### Other transports

`createWebSocketTransport` opens a WebSocket for each call. It supports
subprotocols, binary modes, connection timeouts, and custom `socketFactory`
implementations for tests:

```typescript ignore
import { createWebSocketTransport } from "jsr:@sachitv/avro-typescript";

const emitter = catalog.createEmitter(
  createWebSocketTransport("wss://example.com/rpc"),
);
```

For anything else, pass `createEmitter` a function that returns a new pair of
streams for each request. The emitter writes the request, closes the writable
side, and then reads the response. After that it cancels the readable side,
which has to end the connection if the server does not. Closing the writable
side must not end the connection, which it does for a `Deno.TcpConn`. Use its
`closeWrite()` for that.

#### Connections that stay open

Pass `createEmitter` a connection instead of a function to use it for all calls.
There is one handshake when it is created, and calls can overlap. The listener
needs `mode: "stateful"`. `createWebSocketDuplex` makes a connection from a
WebSocket, on both ends:

```typescript ignore
import { createWebSocketDuplex } from "jsr:@sachitv/avro-typescript";

// Server, here with Deno
Deno.serve((request) => {
  const { socket, response } = Deno.upgradeWebSocket(request);
  const listener = catalog.createListener(createWebSocketDuplex(socket), {
    mode: "stateful",
  });
  listener.addEventListener("error", console.error);
  return response;
});

// Client
const emitter = catalog.createEmitter(
  createWebSocketDuplex(new WebSocket("wss://example.com/rpc")),
);
const [first, second] = await Promise.all([
  catalog.emit("lookup", { sku: "ABC-123" }, emitter),
  catalog.emit("lookup", { sku: "ABC-124" }, emitter),
]);
await emitter.close();
```

Any other pair of a readable and a writable stream of bytes works too, such as a
`Deno.TcpConn`.

For TCP, call `setNoDelay()` of the `Deno.TcpConn`, or `setNoDelay(true)` of the
socket in Node, on both ends. Otherwise the system holds small messages back: in
a test on one computer, 10 calls at the same time took 42 ms without it, and 1
ms with it.

- **The emitter does not connect again.** When the connection ends, all calls
  that are not done fail, `emitter.destroyed` is true, and later calls fail too.
  Create a new emitter then.
- **A one-way message has no response.** The call is done when the message is
  written, and does not tell you whether the server could handle it. What its
  handler throws is in the `error` event of the listener.
- **Responses come as soon as they are ready**, and the `id` in the metadata
  tells which call they are for. If a request has no `id` of four bytes, the
  listener responds in the order of the requests. The emitter expects that order
  from a server that does not send the `id` back, and no response to one-way
  messages, as the specification says.
- **avsc, and Java's `NettyTransceiver` and `NettyServer`**, separate messages
  in another way than the specification says. Use `framing: "netty"` to talk to
  them, with `createEmitter` or with `createListener`. Over HTTP they work
  without it. An emitter with this framing can have 65,535 calls at the same
  time, and calls that you stop count until their response arrives. avsc clients
  with `noPing` do not work, and a connection is for one avsc `scope`.
- **Apache's `avro-js` works too**, as a client and as a server. It starts with
  a handshake only, and answers an `id` with its negative, so a listener makes
  the negative ids of a client that starts that way positive. `avro-js` does not
  tell the server which messages are one-way, so it gets a response to them, and
  reports that as an `orphan response`. The call itself works.
- **The listener closes the connection** when a client sends its protocol and it
  is refused, for the second time. Until then the client can try again.
- **Limits are for each request**, and not for the connection: `requestTimeout`
  and `maxRequestSize`. Receiving a request, handling it and sending the
  response can each take as long as `requestTimeout`. A listener handles at most
  100 requests of a connection at the same time, and does not read from it
  before one is done. A connection without requests stays open.
- `emitter.close()` waits for the calls that are not done, and then closes the
  connection. `emitter.destroy()` closes it at once, and those calls fail.
- `emitter.ping()` checks that the server answers. It calls no handler. Use it
  to find out that a connection is broken, or to keep one open that something
  closes when it is not used. Set a limit with the `requestTimeout` of the
  emitter, or for one ping:
  `emitter.ping({ signal: AbortSignal.timeout(5_000) })`. Both also work with an
  emitter that opens a transport for each call.
- `listener.destroy()` answers the requests that it has, and then closes the
  connection. `listener.destroy(true)` answers them with an error. To wait for
  that, use `listener.waitForClose()`.
- **A request can have at most a million values in array items that take no
  bytes**, such as `null`s, over HTTP too. A few bytes can claim any number of
  those, so `maxRequestSize` does not stop them. In a response the limit is 10
  million.
- **A server that accepts a WebSocket but never answers** keeps calls waiting,
  as there is no limit by default. Set one with
  `createWebSocketDuplex(socket, { connectTimeoutMs: 10_000 })`, or with the
  `requestTimeout` of the emitter.

```mermaid
sequenceDiagram
    participant Client
    participant Server
    Client->>Server: HandshakeRequest + request without a message name
    Server-->>Client: HandshakeResponse (match=BOTH/CLIENT) + empty response
    Client->>Server: Request 1
    Client->>Server: Request 2
    Server-->>Client: Response 2
    Client->>Server: One-way request 3
    Server-->>Client: Response 1
```

The specification does not say how to do this over WebSockets, so there both
ends have to use this library.

#### Calling other libraries

CI checks calls in both directions between this library and these:

|              | HTTP | TCP, or another pair of streams | What to know                                                                                             |
| ------------ | ---- | ------------------------------- | -------------------------------------------------------------------------------------------------------- |
| avsc 5       | yes  | `framing: "netty"`              | Not with `noPing`                                                                                        |
| avro-js 1.12 | yes  | yes                             | With TCP, it reports an `orphan response` after a one-way message                                        |
| Java 1.12    | yes  | yes, with `SocketServer`        | `framing: "netty"` for `NettyServer`. For its clients, do not turn off `exposeProtocol` of your listener |
| Python 1.12  | yes  | none                            | Checked with recorded messages. The same for its clients                                                 |

Over HTTP no `framing` is needed. Apache's library for C++ has no RPC.

In Node, a socket becomes a pair of streams with `toWeb`. This calls an avsc
server over TCP:

```typescript ignore
import net from "node:net";
import { Readable, Writable } from "node:stream";

const socket = net.connect(8080).setNoDelay(true);
const emitter = catalog.createEmitter({
  readable: Readable.toWeb(socket),
  writable: Writable.toWeb(socket),
}, { framing: "netty", requestTimeout: 10_000 });
```

[Moving RPC code from avsc](./MIGRATING_FROM_AVSC.md) has whole programs, and
what is different.

#### Time limits and stopping a call

A listener gives a request 30 seconds. Change that with `requestTimeout`, where
`Infinity` means no limit. After that the client gets an error. The listener
cannot stop the handler, but the handler can do so itself with the `signal` in
its context, for example by passing it on to `fetch`:

```typescript ignore
catalog.on("lookup", async (request, _listener, { signal }) => {
  const response = await fetch(`https://example.com/items`, { signal });
  return await response.json();
});

const handler = createFetchHandler(catalog, { requestTimeout: 5_000 });
```

A call has no limit by default. An emitter has the same option for all of its
calls, and a single call takes a `signal`:

```typescript ignore
const emitter = catalog.createEmitter(transport, { requestTimeout: 10_000 });

await catalog.emit("lookup", { sku: "ABC-123" }, emitter, {
  signal: AbortSignal.timeout(1_000),
});
```

Both fail the call with a `TimeoutError`, or with the reason of another signal.
They also close its connection, unless that is
[used for other calls](#connections-that-stay-open). The server can still have
handled the request.

#### Metadata

Requests and responses can carry metadata, a map from strings to bytes:

```typescript ignore
catalog.on("lookup", (request, _listener, { metadata, responseMetadata }) => {
  console.log("trace", metadata.get("trace"));
  responseMetadata.set("cost", new Uint8Array([2]));
  return { sku: "ABC-123", name: "Sample item" };
});

await catalog.emit("lookup", { sku: "ABC-123" }, emitter, {
  metadata: { trace: new Uint8Array([1]) },
  onMetadata: (metadata) => console.log("cost", metadata.get("cost")),
});
```

The key `id` is taken: it has the number of the request, in both directions.
With `framing: "netty"` that number is in the frame, and there is no `id`.

#### When client and server have different protocols

Client and server do not have to be updated at the same time. They find out in
the handshake that their protocols differ, send each other the text, and resolve
requests and responses like the schemas of a file. This happens on its own:

- The first request to a server that does not know the client's protocol is sent
  twice, the second time with the protocol. The server only handles that one.
  Transport factories are called for each of them.
- Only messages that are used have to be compatible. Calling one that the server
  does not have fails, and the others keep working.
- A `Protocol` remembers the protocols of its servers. Of its clients it
  remembers the last 100, or fewer if their texts are longer than 4 MiB
  together. The others have to send theirs again.
- A call with a one-way message also waits for the server's response, because
  only that tells whether the server has accepted it. This is not so on a
  connection that stays open.

`discoverProtocol` reads the protocol of a server without having one:

```typescript ignore
import {
  createFetchTransport,
  discoverProtocol,
} from "jsr:@sachitv/avro-typescript";

const protocol = await discoverProtocol(
  createFetchTransport("https://example.com/rpc"),
);
console.log(protocol.getMessageNames());
```

It also works over a connection, such as TCP, which it closes afterwards. For
avsc or Java with Netty, add `{ framing: "netty" }`.

There is no time limit by default. Set `requestTimeout` for a server that may
not answer: `discoverProtocol(transport, { requestTimeout: 10_000 })`, with a
transport as above.

Listeners send their protocol to clients that they do not know. With
`exposeProtocol: false` they only do so after the client has sent its own, which
stops `discoverProtocol`, and clients that need it in the first response: those
of Apache's implementations for Java and Python. It does not keep the protocol
secret, as anyone can send a protocol.

#### Observing emitter/listener events

Both emitters and listeners extend `EventTarget` and fire specific lifecycle
events. Hook into these to log handshakes, detect transport errors, or see when
pending calls were interrupted:

Internally, `MessageEndpoint` (the shared base class) calls
`dispatchEvent(new CustomEvent(...))` for `handshake` and `eot` events. A
`CustomEvent` is part of the standard DOM EventTarget API and simply carries an
arbitrary `.detail` payload—in this case the request/response pair or the
pending-count metadata.

```typescript ignore
function attachDiagnostics(endpoint: EventTarget) {
  endpoint.addEventListener("handshake", (event) => {
    const { request, response } = (event as CustomEvent).detail;
    console.log("handshake complete", request, response);
  });

  endpoint.addEventListener("error", (event) => {
    console.error("RPC error", (event as ErrorEvent).error);
  });

  endpoint.addEventListener("eot", (event) => {
    const pending = (event as CustomEvent<{ pending: number }>).detail.pending;
    console.warn("Endpoint closed with pending calls", pending);
  });
}

const readable = new ReadableStream();
const writable = new WritableStream();

const listener = catalog.createListener({
  readable,
  writable,
}, { mode: "stateless" });
attachDiagnostics(listener);

const emitter = catalog.createEmitter(
  createFetchTransport("https://example.com/rpc"),
);
attachDiagnostics(emitter);
```

- `handshake` fires whenever a handshake exchange completes, exposing both the
  outgoing request and received response payloads. Handlers receive a
  `CustomEvent` whose `.detail` contains `{ request, response }`, matching the
  values supplied in `Protocol`'s internal `dispatchHandshake`.
- `error` delivers framing/decoding errors. The error is in `event.error`, and
  also in `event.detail`, in every runtime. Do not use `instanceof ErrorEvent`,
  as Node has no `ErrorEvent` before version 25.
- `eot` (“end of transmission”) reports how many pending requests were
  interrupted when the endpoint shuts down, allowing callers to retry or fail
  outstanding work.
