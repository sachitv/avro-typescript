/**
 * Where a file writer put a block, to find it again without reading the file
 * from its start.
 */
export interface BlockInfo {
  /** Where the block starts, in bytes from the start of the Avro file. */
  offset: number;
  /** Where the block ends, after its sync marker. The next one starts there. */
  end: number;
  /** The number of records in the block. */
  count: number;
}
