#!/bin/sh
# Builds the site at Cloudflare Pages, which has no Deno. DEVELOP.md has the
# settings that go with it.
#
# Node is there, but its `npx` refuses to run in this repository: it looks for the
# exact version in .tool-versions, which is only "22".
set -eu
cd "$(dirname "$0")/../.."
version=$(sed -n 's/^deno //p' .tool-versions)
export DENO_INSTALL="${TMPDIR:-/tmp}/deno-$version"
curl -fsSL https://deno.land/install.sh | sh -s "v$version"
export PATH="$DENO_INSTALL/bin:$PATH"
if [ "${CF_PAGES_BRANCH:-}" = main ]; then
  # Cloudflare only clones the last commit, without tags.
  git fetch --quiet --depth=1 --tags origin
  export DOCS_SITE=https://avro-typescript.sachit.me
  deno task docs:build:versions
else
  deno task docs:build
fi
