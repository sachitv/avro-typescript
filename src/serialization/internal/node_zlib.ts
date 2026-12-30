/** The part of `node:zlib` that the synchronous "deflate" codec uses. */
export interface NodeZlib {
  /** Compresses, without the header and the checksum of zlib. */
  deflateRawSync(data: Uint8Array): Uint8Array;
  /** Decompresses, and ignores bytes after the compressed data. */
  inflateRawSync(data: Uint8Array): Uint8Array;
}

/**
 * Returns `node:zlib`, which Node, Deno and Bun have built in. It is looked up
 * when it is needed, as importing it would break this library in browsers.
 * @throws Error when the runtime does not have it.
 */
export function getNodeZlib(): NodeZlib {
  const { process } = globalThis as {
    process?: { getBuiltinModule?: (name: string) => unknown };
  };
  const zlib = process?.getBuiltinModule?.("node:zlib");
  if (!zlib) {
    throw new Error(
      'This runtime has no synchronous "deflate". Use the asynchronous reader or writer, or pass your own "deflate" codec.',
    );
  }
  return zlib as NodeZlib;
}
