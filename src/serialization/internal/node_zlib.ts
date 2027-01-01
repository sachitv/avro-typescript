/** The part of `node:zlib` that the "deflate" codec uses. */
export interface NodeZlib {
  /** Compresses, without the header and the checksum of zlib. */
  deflateRawSync(data: Uint8Array): Uint8Array;
  /** Decompresses, and ignores bytes after the compressed data. */
  inflateRawSync(data: Uint8Array): Uint8Array;
}

/**
 * Returns `node:zlib`, which Node, Deno and Bun have built in, or undefined when
 * the runtime does not have it. It is looked up when it is needed, as importing
 * it would break this library in browsers.
 *
 * A bundler may add a stand-in for `process` or for this module. If that cannot
 * do the work, it counts as not having it, and this does not throw.
 */
export function findNodeZlib(): NodeZlib | undefined {
  const { process } = globalThis as {
    process?: { getBuiltinModule?: (name: string) => unknown };
  };
  let zlib: Partial<NodeZlib> | undefined;
  try {
    zlib = process?.getBuiltinModule?.("node:zlib") as typeof zlib;
  } catch {
    return undefined;
  }
  return typeof zlib?.deflateRawSync === "function" &&
      typeof zlib.inflateRawSync === "function"
    ? zlib as NodeZlib
    : undefined;
}

/**
 * Returns `node:zlib` in Node only, for the asynchronous codec, which can also
 * use the web streams. In Node, those take long to set up for each block. In
 * Deno and Bun they are about as fast as `node:zlib`, which would only keep the
 * calling thread busy.
 *
 * The user agent tells them apart, as Deno and Bun also have a `process` with
 * the version of Node that they are compatible with. If something replaces it,
 * the streams are used, which work in every runtime.
 */
export function findZlibInNode(): NodeZlib | undefined {
  const { navigator } = globalThis as { navigator?: { userAgent?: string } };
  return navigator?.userAgent?.startsWith("Node.js/")
    ? findNodeZlib()
    : undefined;
}

/**
 * Like {@link findNodeZlib}, for code that cannot do without it.
 * @throws Error when the runtime does not have it.
 */
export function getNodeZlib(): NodeZlib {
  const zlib = findNodeZlib();
  if (!zlib) {
    throw new Error(
      'This runtime has no synchronous "deflate". Use the asynchronous reader or writer, or pass your own "deflate" codec.',
    );
  }
  return zlib;
}
