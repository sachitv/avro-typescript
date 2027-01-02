# Test Data Attribution

Except for those listed under "Generated files", the Avro test files bundled in
this directory are sourced from the official Apache Avro repository.

- **Source snapshot**: https://github.com/apache/avro/tree/main/share/test
- **License**: https://github.com/apache/avro/blob/main/LICENSE.txt

These files remain subject to the original license terms and are provided here
for convenience when running or validating the repository's test suites.

## Generated files

- `multi-block-deflate.avro` was written by this project with Deno 2.9.7. It
  holds rows 0 to 199, as `writeRows` in `src/test/read_golden/corpus.ts` builds
  them, with 3-byte payloads and in 256-byte blocks with the deflate codec. The
  golden read results pin its exact bytes, and deflate output differs between
  Deno versions, so do not regenerate it.
- `golden/read_results.json` is written by `deno task golden:update`.
- `java-logical-fixed-union.avro` was written with the official Java library,
  Avro 1.12.0, using `GenericDatumWriter` and `DataFileWriter` without a codec.
  Its records have one field `u`, a union of null and two decimals on fixed
  types, `a.b.Price` and `a.b.Tax`. The unscaled values are a `Price` of 5, a
  `Tax` of 7, and null.
- `interop/files` is written by `deno task interop:golden`, with Apache's
  libraries 1.12.2 for Java, C++ and Python. All have the values of
  `packages/interop/golden.ts`.
