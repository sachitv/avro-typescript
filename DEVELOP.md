# Development

## Requirements

- The only required tooling is
  [Deno](https://deno.com/manual/getting_started/installation), which covers
  formatting, linting, testing, and local execution.
- `.tool-versions` has the version of Deno that CI uses, and those of Java, Node
  and Python for the `interop` tasks. [mise](https://mise.jdx.dev) installs them
  with `mise install`; Deno itself does not read the file. To change a version,
  change it there and in both files in `.devcontainer`. Java is also in the task
  `interop:install:java`, and Node in `ci.yml` and `scripts/build_npm.ts`. A
  test says what does not match, and if a workflow has a version of its own.

## Devcontainer

- A `.devcontainer` folder is provided; see the overview at
  https://containers.dev/ for context on how devcontainers work.
- In VS Code, install the **Dev Containers** extension, open this repo, and use
  **Dev Containers: Reopen in Container** (or **Open Folder in Container**) from
  the command palette.
- Pick one of the available definitions to get a consistent environment:
  - `deno-only` has Deno, and for the `interop` tasks also Node, Java, Maven,
    Python and clang 23, so that `deno task test:all` runs there.
  - `deno-and-tools` has the same, and coding agents. It mounts their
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
- `deno task interop:npm`: checks the npm package by itself in Node, after
  `deno task npm:build`. CI runs this and the next three with Node 22, 24
  and 26.
- `deno task interop:js`: makes RPC calls between this library and the other
  libraries for JavaScript, avsc and avro-js, over HTTP and TCP. It installs
  them in `packages/interop/`. What is known to fail is in `expectedFailures`,
  and something there that starts to work fails the run too.
- `deno task interop:js:npm`: the same with the npm package in Node, after
  `deno task npm:build`. CI runs both.
- `deno task interop:guide`: runs the programs in the page about moving from
  avsc, in `packages/docs`, in Node, each client with each server. It also needs
  `deno task npm:build`.
- `deno task interop:java`: the same calls between this library and Apache's
  library for Java. It needs a JDK (21 or later) and Maven. CI runs it too.
- `deno task interop:serialization`: writes and reads random data with both, and
  compares the results. CI runs the same 200 seeds each time. For others, add
  `--from=200 --to=300`. A failure prints the command that repeats its first
  seed. `interop:serialization:no-codegen` and `interop:serialization:refused`
  do it without generated code. CI runs `interop:serialization:all`, which does
  all three at the same time. Differences that are known are in
  `EXPECTED_DIFFERENCES`, and in `LIBRARIES` for the next two.
- `deno task interop:cpp` and `deno task interop:python`: the same for Apache's
  libraries for C++ and Python, but only values and files. The first compiles
  with clang 23 as C++26, and keeps the library in `packages/interop/cpp/build`.
  Before you run them for the first time, `deno task interop:install` installs
  what they need, which the devcontainers have already. `PYTHON` can have the
  path of another Python.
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
- `deno task interop:all`: runs all of these, except for `interop:lint` and the
  two that write files.
- `deno task test:all`: runs everything that CI checks, which takes about 9
  minutes. It needs the tools of CI, and there are two ways to have them:
  - `deno task test:all:devcontainer` runs it in the devcontainer `deno-only`,
    and only needs Docker. The first time, it makes the container. It has Node
    22, and CI also has Node 24 and 26. If an `interop:install` task changes,
    remove the container, to get a new one.
  - On Ubuntu or Debian without a container, install Python with `venv`, and
    Node 22.18 or later from nodejs.org or with nvm. The Node in the packages of
    Ubuntu cannot run TypeScript files. Then run `deno task interop:install`
    and, without Java and Maven, `deno task interop:install:java`. They use
    `sudo` for `apt-get` by themselves, so do not run them with it. Then run
    `deno task test:all`.
- `deno task coverage`: builds on the `test` task to emit coverage data to the
  `coverage` directory; serve the results with `deno task serve:coverage` if you
  want an HTML report that you can view in your browser.

## Documentation

`packages/docs` is the site with the documentation. It is a package of its own,
as `packages/interop` is, and not part of what is published.

- `deno task docs:dev`: serves the site while you write. It builds the library
  of your branch when it starts.
- `deno task docs:test`: runs every program in `packages/docs/examples` in Deno,
  and compares what it logs with the `.out` file next to it. After a change,
  write these files with `deno task docs:test:update`, and review the diff.
- `deno task docs:build`: writes the site to `packages/docs/dist`. For a site in
  a folder, such as on GitHub Pages, set `DOCS_SITE=https://sachitv.github.io`
  and `DOCS_BASE=/avro-typescript`.
- `deno task docs:test:site`: runs the same programs in Chromium and Firefox,
  and checks the links, the diagrams, the editor and the layout on a phone. It
  needs `deno task docs:build`, and the first time
  `deno task docs:install:browsers`.
- `deno task docs:lint`: checks the format and the types.

The footer and Markdown exports show the package version or release tag, branch,
and commit recorded when the browser library was built. Local builds flag
uncommitted changes. To include a name in a local build, set `DOCS_BUILD_AUTHOR`
to the name you want displayed in the resulting pages.

After a change of the version in `deno.jsonc`, run `deno install --frozen=false`
in `packages/docs`, as its lock file has the version too. A test checks it.

To add an example, write `packages/docs/examples/name.ts`, run
`deno task docs:test:update`, and put `<Example name="name" />` in a page.
Programs in `examples/server` only run in Deno, and not in a browser. A page
cannot have TypeScript that is not from an example, so that all of it is tested.
Diagrams are in `packages/docs/diagrams`, as Mermaid. They begin with their
size, so that the page does not move when they are drawn, and `docs:test:site`
says what it has to be. A new page also goes in `packages/docs/src/sections.ts`.

The first two programs in the README are those of the examples `quickstart` and
`quickstart_file`, which a test checks.

### Hosting

CI builds and tests the site for every change, in `.github/workflows/docs.yml`.
Cloudflare Pages is connected to the repository, and builds and deploys it on
its own, without a token at GitHub. `main` goes to
<https://avro-typescript.sachit.me>. Cloudflare does not wait for CI, so merge
only when the `docs` check has passed.

**Each branch gets a preview** of the docs when you push it:

- Cloudflare comments on the pull request with two addresses. That of the
  branch, such as `docs-site.avro-typescript.pages.dev` for `docs/site`, always
  has its last build. The other one stays at that commit.
- Only a push that changes one of the build watch paths below makes a new one.
- Search engines do not index previews.

**The site also has releases**, next to `main`: the newest one of each of the
last two major versions, in a folder such as `/1.2.0/`. The sidebar links to
them.

- `deno task docs:build:versions` builds them, from the tag of each. Cloudflare
  only does so for `main`. Releases from before this was there are left out.
- The folder of an older release leads to the newest one of its major version,
  or to `/` if that is no longer built.
- The release workflow starts a build with the secret `CLOUDFLARE_DEPLOY_HOOK`,
  a deploy hook for `main` from the settings of the project at Cloudflare.
  Without it, the release is there after the next push to `main` that builds the
  site.

A configuration rule of the `sachit.me` zone at Cloudflare turns off Rocket
Loader and Email Obfuscation for this site. Rocket Loader delays scripts, so a
click on Run was lost when it came right after the page had loaded. Email
Obfuscation changes the addresses in the examples. `pages.dev` has neither, so a
preview does not show such problems.

It is Pages and not Workers, as the address of a preview on `workers.dev` has
the name of the Cloudflare account in it. The settings of the project are:

- Production branch: `main`, with previews for all other branches.
- Root directory: `packages/docs`. In the main folder, Cloudflare would try to
  install all of `.tool-versions`, and it cannot install Deno or Java.
- Build command: `./build_cloudflare.sh`, which installs Deno first.
- Build output directory: `dist`.
- Variable `SKIP_DEPENDENCY_INSTALL`: `1`, as Deno installs the packages.
- Build watch paths: `src/*`, `packages/docs/*`, `deno.jsonc` and
  `.tool-versions`.
- Comments on pull requests: on, for the address of the preview.

## Git hooks

Run the bundled `scripts/pre-commit.sh` before every commit by symlinking it
into your local hook directory. From the repo root:

```bash
deno task setup-hooks
```

The script still shares the fmt+lint pipeline defined in `scripts/`, but this
approach avoids any extra tooling: the symlink directly points Git at the shell
script so it executes automatically on every commit.
