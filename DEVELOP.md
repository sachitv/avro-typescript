# Development

## Requirements

- The only required tooling is
  [Deno](https://deno.com/manual/getting_started/installation), which covers
  formatting, linting, testing, and local execution.

## Devcontainer

- A `.devcontainer` folder is provided; see the overview at
  https://containers.dev/ for context on how devcontainers work.
- In VS Code, install the **Dev Containers** extension, open this repo, and use
  **Dev Containers: Reopen in Container** (or **Open Folder in Container**) from
  the command palette.
- Pick one of the available definitions to get a consistent environment:
  - `deno-only` has Deno, and for the `interop` tasks also Node, Java, Maven and
    Python. Only `interop:cpp` and `interop:golden` do not run there, as they
    need Docker.
  - `deno-and-tools` has Deno, Node and coding agents. It mounts their
    credentials from your home folder, so these files have to exist.

## Workflows

- `deno fmt`: runs the formatter configured by Deno to keep the TypeScript
  sources consistent before committing or submitting a pull request.
- `deno lint`: checks for style and static analysis warnings using the default
  Deno lint rules (customize in `deno.jsonc` if necessary).
- `deno task test`: executes the test suite.
- `deno task test:codegen`: executes the test suite with generated code turned
  on, as it is for users of the main entry point. Most tests import modules
  directly, and so run without it in `deno task test`. CI runs both.
- `deno task test:codegen:refused`: the same again in a runtime that refuses
  `new Function`, where the library has to fall back. CI runs this as well.
- `deno task interop:lint`: checks the format of `packages/interop`, and lints
  it. That is a package of its own for the tests against other libraries, and
  not part of `deno fmt`, `deno lint`, `deno task test` or what is published.
- `deno task interop:js`: makes RPC calls between this library and the other
  libraries for JavaScript, avsc and avro-js, over HTTP and TCP. It installs
  them in `packages/interop/`. What is known to fail is in `expectedFailures`,
  and something there that starts to work fails the run too.
- `deno task interop:js:npm`: the same with the npm package in Node, after
  `deno task npm:build`. CI runs both.
- `deno task interop:guide`: runs the programs in `MIGRATING_FROM_AVSC.md` in
  Node, each client with each server. It also needs `deno task npm:build`.
- `deno task interop:java`: the same calls between this library and Apache's
  library for Java. It needs a JDK (21 or later) and Maven. CI runs it too.
- `deno task interop:serialization`: writes and reads random data with both, and
  compares the results. CI runs the same 200 seeds each time. For others, add
  `--from=200 --to=300`. A failure prints the seed, so `--from=7 --to=8` repeats
  only that one. Differences that are known are in `EXPECTED_DIFFERENCES`, and
  in `LIBRARIES` for the next two.
- `deno task interop:cpp` and `deno task interop:python`: the same for Apache's
  libraries for C++ and Python, but only values and files. The first needs
  Docker. Before you run the second for the first time,
  `deno task interop:install` installs what it needs, which `deno-only` has
  already. `PYTHON` can have the path of another Python.
- `deno task interop:fuzz`: reads damaged data in every way, which must all give
  the same value or an error.
- `deno task interop:golden`: writes `test-data/interop/files` again, with all
  three libraries. `deno task test` reads these files.
- `deno task interop:golden:rpc`: records the RPC calls in
  `test-data/interop/rpc/python` again, with the library for Python.

  CI runs `interop:cpp` and `interop:python` for every change, with the same 200
  seeds each time. Every night it runs the comparison for Java and the damaged
  data with new seeds, and opens an issue if something fails. If a seed shows a
  bug, add it to the tests.
- `deno task coverage`: builds on the `test` task to emit coverage data to the
  `coverage` directory; serve the results with `deno task serve:coverage` if you
  want an HTML report that you can view in your browser.

## Git hooks

Run the bundled `scripts/pre-commit.sh` before every commit by symlinking it
into your local hook directory. From the repo root:

```bash
chmod +x scripts/pre-commit.sh
ln -sf ../../scripts/pre-commit.sh .git/hooks/pre-commit
```

The script still shares the fmt+lint pipeline defined in `scripts/`, but this
approach avoids any extra tooling: the symlink directly points Git at the shell
script so it executes automatically on every commit.
