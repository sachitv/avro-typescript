#!/bin/bash
# Builds the C++ side of the tests in packages/interop/, with Apache's library 1.12.2.
# `deno task interop:cpp` runs it, and `deno task interop:install:cpp` installs
# what it needs. `CC` and `CXX` can have another compiler that knows C++26.
set -euo pipefail
cd "$(dirname "$0")"

# The commit of the tag release-1.12.2.
COMMIT=8fa2067f70e3012cb3fd9a8839cd97e8c7cc1772
CC=${CC:-clang-23}
CXX=${CXX:-clang++-23}
STANDARD=26
# Without this, clang refuses the version 10 of fmt in Ubuntu 26.04 and Debian 13
# as C++20 or later. Then fmt checks its formats when they are used.
# And with fmt inside, the program also runs where it is not installed, which CI
# needs for the one in its cache.
FLAGS=(-DFMT_CONSTEVAL= -DFMT_HEADER_ONLY)
AVRO=build/avro-$COMMIT
# Another compiler cannot always use what the first has built, and a devcontainer
# has the same folder. Other flags in this script need a new one too.
LIBRARY=$AVRO/build-$({ "$CXX" --version; cat build.sh; } | cksum | cut -d " " -f 1)

mkdir -p build
# If something fails, nobody must run the old one.
rm -f build/peer
# Each part is only kept if it is complete.
if [ ! -d "$AVRO" ]; then
  rm -rf build/download
  mkdir build/download
  curl -fsSL "https://github.com/apache/avro/archive/$COMMIT.tar.gz" |
    tar -xz -C build/download "avro-$COMMIT/lang/c++" \
      "avro-$COMMIT/share/VERSION.txt"
  mv "build/download/avro-$COMMIT" "$AVRO"
fi
if [ ! -f "$LIBRARY/complete" ]; then
  rm -rf "$LIBRARY"
  # It takes the codecs that it finds, and then needs more libraries here.
  cmake -S "$AVRO/lang/c++" -B "$LIBRARY" -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_C_COMPILER="$CC" -DCMAKE_CXX_COMPILER="$CXX" \
    -DCMAKE_CXX_STANDARD="$STANDARD" -DCMAKE_CXX_FLAGS="-w ${FLAGS[*]}" \
    -DAVRO_BUILD_TESTS=OFF -DAVRO_BUILD_EXECUTABLES=OFF \
    -DAVRO_BUILD_SHARED=OFF -DCMAKE_DISABLE_FIND_PACKAGE_Snappy=ON \
    -DCMAKE_DISABLE_FIND_PACKAGE_zstd=ON >/dev/null
  cmake --build "$LIBRARY" --parallel "$(nproc)" >/dev/null
  touch "$LIBRARY/complete"
fi
"$CXX" "-std=c++$STANDARD" "${FLAGS[@]}" -O1 -I"$AVRO/lang/c++/include/avro" \
  -I"$LIBRARY" peer.cc "$LIBRARY/libavrocpp_s.a" -lz -o build/peer
