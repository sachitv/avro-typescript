# Test Data Attribution

Except for those listed under "Generated files", the Avro test files bundled in
this directory are sourced from the official Apache Avro repository.

- **Source snapshot**: https://github.com/apache/avro/tree/main/share/test
- **License**: https://github.com/apache/avro/blob/main/LICENSE.txt

These files remain subject to the original license terms and are provided here
for convenience when running or validating the repository's test suites.

## Generated files

- `multi-block-deflate.avro` was written by this project at commit `09b51e0`
  with Deno 2.9.7, by `writeRowsDeflate(200, 256)` in
  `src/test/read_golden/read_golden.ts`. The golden read results pin its exact
  bytes, and deflate output differs between Deno versions, so do not regenerate
  it.
- `golden/read_results.json` is written by `deno task golden:update`.
