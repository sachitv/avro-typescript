#!/bin/bash
# Installs what build.sh needs, on Debian or Ubuntu. Their own clang is older, so
# this one is from the packages of LLVM.
# `deno task interop:install:cpp` runs it.
set -euo pipefail

CLANG=23
KEY=/etc/apt/keyrings/apt.llvm.org.asc
# shellcheck source=/dev/null
CODENAME=$(. /etc/os-release && echo "$VERSION_CODENAME")

install() {
  sudo apt-get update -qq
  sudo apt-get install -y -qq --no-install-recommends "$@"
}

install ca-certificates curl
sudo mkdir -p "$(dirname "$KEY")"
curl -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key | sudo tee "$KEY" >/dev/null
echo "deb [signed-by=$KEY] https://apt.llvm.org/$CODENAME/ llvm-toolchain-$CODENAME-$CLANG main" |
  sudo tee /etc/apt/sources.list.d/avro-typescript-llvm.list >/dev/null
install "clang-$CLANG" cmake make libfmt-dev zlib1g-dev
