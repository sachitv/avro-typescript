# The C++ side of the tests in interop/, with Apache's library 1.12.2.
FROM debian:trixie-slim
RUN apt-get update -qq \
  && apt-get install -y -qq --no-install-recommends \
    g++ cmake make curl ca-certificates \
    zlib1g-dev libfmt-dev >/dev/null
# The commit of the tag release-1.12.2.
ARG COMMIT=8fa2067f70e3012cb3fd9a8839cd97e8c7cc1772
RUN mkdir /avro \
  && curl -fsSL "https://github.com/apache/avro/archive/$COMMIT.tar.gz" \
    | tar -xz -C /avro --strip-components=1 \
      "avro-$COMMIT/lang/c++" "avro-$COMMIT/share/VERSION.txt"
RUN cmake -S /avro/lang/c++ -B /build -DCMAKE_BUILD_TYPE=Release \
    -DAVRO_BUILD_TESTS=OFF -DAVRO_BUILD_EXECUTABLES=OFF \
    -DAVRO_BUILD_SHARED=OFF -DCMAKE_CXX_FLAGS=-w >/dev/null \
  && make -C /build -j"$(nproc)" >/dev/null
COPY peer.cc /
RUN g++ -std=c++17 -O1 -I/avro/lang/c++/include/avro -I/build /peer.cc \
    /build/libavrocpp_s.a -lfmt -lz -o /usr/local/bin/peer
ENTRYPOINT ["peer"]
