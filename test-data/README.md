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
- `python-deflate.avro` was written by the Apache Avro Python library 1.12.2. It
  holds the one string `hello hello hello hello` with the deflate codec, and its
  block keeps three bytes after the end of the deflate data, as that library
  writes it.
- `golden/read_results.json` is written by `deno task golden:update`.
