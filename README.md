# Avro TypeScript

[![JSR Version](https://img.shields.io/jsr/v/%40sachitv/avro-typescript?style=flat&logo=jsr&logoColor=white&label=)](https://jsr.io/@sachitv/avro-typescript)
[![CI](https://github.com/sachitv/avro-typescript/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/sachitv/avro-typescript/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![codecov](https://codecov.io/gh/sachitv/avro-typescript/branch/main/graph/badge.svg?token=0SWSYMKPT8)](https://codecov.io/gh/sachitv/avro-typescript)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat)](https://opensource.org/licenses/MIT)

Read and write [Apache Avro](https://avro.apache.org/) data, and call services
over Avro RPC, in Deno, Node.js, Bun and browsers. It has no dependencies.

**[Documentation and playground](https://avro-typescript.sachit.me)**

## Install

```sh
deno add jsr:@sachitv/avro-typescript     # Deno
npx jsr add @sachitv/avro-typescript      # Node.js 22 or later
bunx jsr add @sachitv/avro-typescript     # Bun
```

## Write and read a value

```typescript
import { createType } from "@sachitv/avro-typescript";

const user = createType({
  type: "record",
  name: "User",
  fields: [
    { name: "id", type: "long" },
    { name: "name", type: "string" },
    { name: "email", type: ["null", "string"], default: null },
  ],
}, { longEncoding: "number", wrapUnions: "auto" });

const ada = { id: 1, name: "Ada", email: "ada@example.com" };
const bytes = new Uint8Array(user.toSyncBuffer(ada));

console.log(`${bytes.length} bytes, and ${JSON.stringify(ada).length} as JSON`);
console.log(user.fromBytes(bytes));
```

```text
22 bytes, and 47 as JSON
{ id: 1, name: "Ada", email: "ada@example.com" }
```

The two options give plain JavaScript values. Without them, a `long` is a bigint
and a value of a union is wrapped, such as `{ string: "ada@example.com" }`. See
[Numbers] and [Unions].

## Write and read a file

```typescript
import { AvroReader, AvroWriter } from "@sachitv/avro-typescript";

// Any WritableStream works: a file, an upload, or this one in memory.
const { readable, writable } = new TransformStream<Uint8Array>();
const file = new Response(readable).arrayBuffer();

const writer = AvroWriter.toStream(writable, {
  schema: {
    type: "record",
    name: "Reading",
    fields: [
      { name: "station", type: "string" },
      { name: "celsius", type: "double" },
    ],
  },
  codec: "deflate",
});
await writer.append({ station: "SFO", celsius: 14.5 });
await writer.append({ station: "BOM", celsius: 31 });
await writer.close();

const reader = AvroReader.fromBuffer(await file);
for await (const record of reader.iterRecords()) {
  console.log(record);
}
await reader.close();
```

```text
{ station: "SFO", celsius: 14.5 }
{ station: "BOM", celsius: 31 }
```

There is also `AvroReader.fromUrl`, `fromStream` and `fromBlob`.

## Documentation

**<https://avro-typescript.sachit.me>** has all guides. Their examples run in
your browser, and the [playground] has autocomplete. For coding agents, there is
[`llms.txt`](https://avro-typescript.sachit.me/llms.txt).

- **Schemas and values**: [types], [logical types], and [changing a schema]
- **Files**: [reading] and [writing]
- **RPC**: [calls], [HTTP], and [connections that stay open]
- **Reference**: [differences from the specification], [moving from avsc], and
  [benchmarks]

[Numbers]: https://avro-typescript.sachit.me/schemas/numbers/
[Unions]: https://avro-typescript.sachit.me/schemas/unions/
[types]: https://avro-typescript.sachit.me/schemas/types/
[logical types]: https://avro-typescript.sachit.me/schemas/logical-types/
[changing a schema]: https://avro-typescript.sachit.me/schemas/evolution/
[reading]: https://avro-typescript.sachit.me/files/reading/
[writing]: https://avro-typescript.sachit.me/files/writing/
[calls]: https://avro-typescript.sachit.me/rpc/calls/
[HTTP]: https://avro-typescript.sachit.me/rpc/http/
[connections that stay open]: https://avro-typescript.sachit.me/rpc/connections/
[differences from the specification]: https://avro-typescript.sachit.me/reference/specification/
[moving from avsc]: https://avro-typescript.sachit.me/reference/moving-from-avsc/
[playground]: https://avro-typescript.sachit.me/playground/
[benchmarks]: https://avro-typescript.sachit.me/reference/benchmarks/

[JSR](https://jsr.io/@sachitv/avro-typescript/doc) has every class, function and
type. There are example projects for
[Deno](https://github.com/sachitv/deno-example-avro-typescript),
[Node.js](https://github.com/sachitv/node-example-avro-typescript) and
[Bun](https://github.com/sachitv/bun-example-avro-typescript).

## Development

See [DEVELOP.md](./DEVELOP.md). The documentation is in
[`packages/docs`](https://github.com/sachitv/avro-typescript/tree/main/packages/docs),
and `deno task docs:dev` serves it with the library of your branch.
