/**
 * Parses the header at the start of an Avro object container file.
 *
 * The header is the magic bytes `Obj\x01`, a metadata map (holding the writer
 * schema under `avro.schema` and the codec under `avro.codec`), and the
 * 16-byte sync marker that also ends every block. Every reader parses it
 * first, and its length is the offset of the first block.
 *
 * `HeaderParser` works on a prefix of the file and returns a `NeedMore` when
 * the prefix is too short, so a reader can start with a small first read and
 * grow it only for files with large metadata. `maxHeaderBytes` bounds that
 * growth, since metadata lengths come from the file itself. The schema is
 * returned as parsed JSON; building a `Type` from it is left to the caller.
 *
 * @module
 */

import {
  checkMagic,
  failHeader,
  MetadataReader,
  parseSchema,
  readSyncMarker,
} from "./internal/header_sections.ts";
import { MAGIC_BYTES } from "../avro_constants.ts";
import { resolveCodecName } from "./codec.ts";
import { checkByteLimit, DEFAULT_MAX_HEADER_BYTES } from "./limits.ts";
import { isNeedMore, type NeedMore } from "./need_more.ts";

/** The parsed header of an Avro object container file. */
export interface ContainerHeader {
  /** Header metadata. Values are copies, independent of the input bytes. */
  meta: Map<string, Uint8Array>;
  /** The writer schema, parsed from the `avro.schema` metadata JSON. */
  schema: unknown;
  /** The codec name; `"null"` when `avro.codec` is missing or empty. */
  codec: string;
  /** The 16-byte sync marker, copied from the input bytes. */
  sync: Uint8Array;
  /** Header length in bytes, which is also the offset of the first block. */
  length: number;
}

/** Options for {@link HeaderParser}. */
export interface ParseHeaderOptions {
  /**
   * Largest header, in bytes, the parser accepts. Metadata lengths come from
   * the file, so without a cap a corrupt or hostile length prefix could make a
   * caller that follows `minBytes` read or buffer arbitrarily much. Defaults to
   * {@link DEFAULT_MAX_HEADER_BYTES}.
   */
  maxHeaderBytes?: number;
}

/**
 * Parses one object container file header.
 *
 * The header is the magic bytes, a metadata map of string keys to byte values,
 * and a sync marker. Parsing is synchronous and does no I/O: when the bytes end
 * before the header does, {@link HeaderParser.parse} returns a {@link NeedMore}
 * and the caller calls it again with a longer prefix of the file. The metadata
 * already read is kept, so a header that arrives in many pieces is not parsed
 * again from the start each time.
 *
 * Each section is parsed by its own internal helper, in file order:
 * `checkMagic`, `MetadataReader`, `readSyncMarker`, then `parseSchema` (see
 * `internal/header_sections.ts`). The helpers report a short input as a
 * {@link NeedMore}; this class is the one place that holds those requests to
 * `maxHeaderBytes`. The helpers never see more than `maxHeaderBytes` bytes,
 * even when the caller passes a whole file, so an oversized header costs no
 * more to reject than the limit allows.
 */
export class HeaderParser {
  #maxHeaderBytes: number;
  #metadata = new MetadataReader(MAGIC_BYTES.length);

  /**
   * Creates a parser for one file's header.
   * @param options Parser limits.
   * @throws RangeError when `maxHeaderBytes` is not a positive safe integer.
   */
  constructor(options?: ParseHeaderOptions) {
    this.#maxHeaderBytes = checkByteLimit(
      "maxHeaderBytes",
      options?.maxHeaderBytes ?? DEFAULT_MAX_HEADER_BYTES,
    );
  }

  /**
   * Parses the header, or as much of it as `bytes` holds. Once this has
   * returned the header, calling it again returns an equal one, which
   * shares its `meta` map.
   *
   * @param bytes A prefix of the file, at least as long as in the last call.
   * @returns The header, or a {@link NeedMore}. `minBytes` is present when the
   * parser knows how long a prefix it needs, and never exceeds
   * `maxHeaderBytes`.
   * @throws InvalidMagicError when the available bytes do not start with the
   * Avro magic, even if fewer than four bytes are available.
   * @throws InvalidHeaderError when the metadata map is malformed, the schema
   * is missing, the schema is not valid JSON, or the header needs more than
   * `maxHeaderBytes` bytes.
   */
  parse(bytes: Uint8Array): ContainerHeader | NeedMore {
    // Never scan past the limit, even when the caller passes a whole file. A
    // header longer than the limit then runs out of bytes in this view, and
    // withinLimit rejects the resulting request for more.
    if (bytes.length > this.#maxHeaderBytes) {
      bytes = bytes.subarray(0, this.#maxHeaderBytes);
    }

    const magic = checkMagic(bytes);
    if (magic !== undefined) {
      return withinLimit(magic, bytes.length, this.#maxHeaderBytes);
    }

    const metadata = this.#metadata.read(bytes);
    if (isNeedMore(metadata)) {
      return withinLimit(metadata, bytes.length, this.#maxHeaderBytes);
    }

    const sync = readSyncMarker(bytes, metadata.next);
    if (isNeedMore(sync)) {
      return withinLimit(sync, bytes.length, this.#maxHeaderBytes);
    }

    const { meta } = metadata;
    return {
      meta,
      schema: parseSchema(meta),
      codec: resolveCodecName(meta),
      sync: sync.sync,
      length: sync.next,
    };
  }
}

/** Throws when a header of `needed` bytes would exceed the limit. */
function assertWithinLimit(needed: number, maxHeaderBytes: number): void {
  if (needed > maxHeaderBytes) {
    failHeader(
      `header needs at least ${needed} bytes, more than maxHeaderBytes (${maxHeaderBytes})`,
    );
  }
}

/**
 * Passes a section's request for more bytes on to the caller, unless meeting
 * it would take the header past the limit. A request without `minBytes` still
 * needs one byte beyond the `available` bytes.
 */
function withinLimit(
  request: NeedMore,
  available: number,
  maxHeaderBytes: number,
): NeedMore {
  assertWithinLimit(request.minBytes ?? available + 1, maxHeaderBytes);
  return request;
}
