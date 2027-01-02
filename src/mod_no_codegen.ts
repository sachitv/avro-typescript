/**
 * The whole library without the part that makes code while running, for runtimes
 * that do not allow that, such as Cloudflare Workers or a page whose
 * security policy has no `unsafe-eval`. It is the same API as the main entry
 * point, and slower at some schemas.
 *
 * The main entry point also works in those runtimes, as it falls back. This one
 * has no such code at all, for bundles that may not contain it.
 *
 * @module
 */

// Core Avro functionality
export { AvroReader } from "./avro_reader.ts";
export { AvroWriter } from "./avro_writer.ts";
export { SyncAvroReader } from "./avro_reader_sync.ts";
export { SyncAvroWriter } from "./avro_writer_sync.ts";
export { createType } from "./type/create_type.ts";
export type { LongEncoding, ValueOptions } from "./type/create_type.ts";

// Schema types
export { Type } from "./schemas/type.ts";
export { BaseType } from "./schemas/base_type.ts";
export { PrimitiveType } from "./schemas/primitive/primitive_type.ts";
export { FixedSizeBaseType } from "./schemas/primitive/fixed_size_base_type.ts";
export { NamedType } from "./schemas/complex/named_type.ts";
export {
  LogicalType,
  NamedLogicalType,
  withLogicalTypeJSON,
} from "./schemas/logical/logical_type.ts";

// Primitive types
export { BooleanType } from "./schemas/primitive/boolean_type.ts";
export { IntType } from "./schemas/primitive/int_type.ts";
export { LongType } from "./schemas/primitive/long_type.ts";
export { SafeLongType } from "./schemas/primitive/safe_long_type.ts";
export { FloatType } from "./schemas/primitive/float_type.ts";
export { DoubleType } from "./schemas/primitive/double_type.ts";
export { BytesType } from "./schemas/primitive/bytes_type.ts";
export { StringType } from "./schemas/primitive/string_type.ts";
export { NullType } from "./schemas/primitive/null_type.ts";

// Complex types
export { RecordType } from "./schemas/complex/record_type.ts";
export { ArrayType } from "./schemas/complex/array_type.ts";
export { MapType } from "./schemas/complex/map_type.ts";
export { UnionType } from "./schemas/complex/union_type.ts";
export type { UnionWrapping } from "./schemas/complex/union_type.ts";
export { EnumType } from "./schemas/complex/enum_type.ts";
export { FixedType } from "./schemas/complex/fixed_type.ts";

// Logical types
export { UuidLogicalType } from "./schemas/logical/uuid_logical_type.ts";
export { DecimalLogicalType } from "./schemas/logical/decimal_logical_type.ts";
export { DurationLogicalType } from "./schemas/logical/duration_logical_type.ts";
export { DateLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { TimeMillisLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { TimeMicrosLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { TimestampMillisLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { TimestampMicrosLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { TimestampNanosLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { LocalTimestampMillisLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { LocalTimestampMicrosLogicalType } from "./schemas/logical/temporal_logical_types.ts";
export { LocalTimestampNanosLogicalType } from "./schemas/logical/temporal_logical_types.ts";

// Schema utilities
export { Resolver } from "./schemas/resolver.ts";
export {
  RecordResolverCache,
  type ResolverOptions,
} from "./schemas/complex/record_resolver_cache.ts";
export { ValidationError } from "./schemas/error.ts";
export { safeStringify } from "./schemas/json.ts";

// Serialization
export type {
  AvroFileParserOptions,
  AvroHeader,
  ParsedAvroHeader,
} from "./serialization/avro_file_parser.ts";
export type { AvroWriterOptions } from "./serialization/avro_file_writer.ts";
export type { BlockInfo } from "./serialization/block_info.ts";
export { AvroFileParser } from "./serialization/avro_file_parser.ts";
export { AvroFileWriter } from "./serialization/avro_file_writer.ts";
export type { SyncAvroFileParserOptions } from "./serialization/avro_file_parser_sync.ts";
export type { SyncAvroWriterOptions } from "./serialization/avro_file_writer_sync.ts";
export { SyncAvroFileParser } from "./serialization/avro_file_parser_sync.ts";
export { SyncAvroFileWriter } from "./serialization/avro_file_writer_sync.ts";
export type { ContainerLimits } from "./serialization/container/limits.ts";
export {
  AvroContainerError,
  InvalidBlockError,
  InvalidHeaderError,
  InvalidMagicError,
  SyncMismatchError,
  TruncatedFileError,
  UnsupportedCodecError,
} from "./serialization/container/errors.ts";
export {
  BLOCK_TYPE,
  HEADER_TYPE,
  MAGIC_BYTES,
} from "./serialization/avro_constants.ts";

// Buffers
export type {
  IReadableAndWritableBuffer,
  IReadableBuffer,
  IWritableBuffer,
} from "./serialization/buffers/buffer.ts";
export type {
  ISyncReadable,
  ISyncWritable,
} from "./serialization/buffers/buffer_sync.ts";
export {
  ReadBufferError,
  WriteBufferError,
} from "./serialization/buffers/buffer_error.ts";
export { BlobReadableBuffer } from "./serialization/buffers/blob_readable_buffer.ts";
export {
  InMemoryReadableBuffer,
  InMemoryWritableBuffer,
} from "./serialization/buffers/in_memory_buffer.ts";
export {
  SyncInMemoryReadableBuffer,
  SyncInMemoryWritableBuffer,
} from "./serialization/buffers/in_memory_buffer_sync.ts";

// Streams
export type {
  IChunkSink,
  IChunkSource,
  ILockableChunkSource,
} from "./serialization/streams/streams.ts";
export { ChunkSource } from "./serialization/streams/chunk_source.ts";
export { SyncChunkSource } from "./serialization/streams/chunk_source_sync.ts";
export { StreamChunkSource } from "./serialization/streams/stream_chunk_source.ts";
export { StreamChunkSink } from "./serialization/streams/stream_chunk_sink.ts";
export { ChunkSourceBuffer } from "./serialization/streams/chunk_source_buffer.ts";
export { ChunkSinkBuffer } from "./serialization/streams/chunk_sink_buffer.ts";
export { WindowedChunkSourceBuffer } from "./serialization/streams/windowed_chunk_source_buffer.ts";
export { ForwardOnlyChunkSourceBuffer } from "./serialization/streams/forward_only_chunk_source_buffer.ts";
export type {
  ISyncChunkSink,
  ISyncChunkSource,
  ISyncLockableChunkSource,
} from "./serialization/streams/streams_sync.ts";
export { SyncChunkSourceBuffer } from "./serialization/streams/chunk_source_buffer_sync.ts";
export { SyncChunkSinkBuffer } from "./serialization/streams/chunk_sink_buffer_sync.ts";
export { SyncBytesChunkSource } from "./serialization/streams/bytes_chunk_source_sync.ts";
export { SyncBytesChunkSink } from "./serialization/streams/bytes_chunk_sink_sync.ts";

// Encoders/Decoders
export type { Encoder } from "./serialization/encoders/encoder.ts";
export type {
  SyncEncoder,
  SyncEncoderRegistry,
} from "./serialization/encoders/encoder_sync.ts";
export type { Decoder } from "./serialization/decoders/decoder.ts";
export type {
  SyncDecoder,
  SyncDecoderRegistry,
} from "./serialization/decoders/decoder_sync.ts";
export { NullEncoder } from "./serialization/encoders/null_encoder.ts";
export { DeflateEncoder } from "./serialization/encoders/deflate_encoder.ts";
export { NullEncoderSync } from "./serialization/encoders/encoder_null_sync.ts";
export { DeflateEncoderSync } from "./serialization/encoders/encoder_deflate_sync.ts";
export { NullDecoder } from "./serialization/decoders/null_decoder.ts";
export { DeflateDecoder } from "./serialization/decoders/deflate_decoder.ts";
export { NullDecoderSync } from "./serialization/decoders/decoder_null_sync.ts";
export { DeflateDecoderSync } from "./serialization/decoders/decoder_deflate_sync.ts";

// Taps
export type { ReadableTapLike, WritableTapLike } from "./serialization/tap.ts";
export { ReadableTap, WritableTap } from "./serialization/tap.ts";
export type { SyncReadableTapLike } from "./serialization/tap_sync.ts";
export { SyncReadableTap } from "./serialization/tap_sync.ts";

// Utilities
export { decode, encode } from "./serialization/text_encoding.ts";

// RPC - Protocols
export { Protocol } from "./rpc/protocol_core.ts";
export { discoverProtocol } from "./rpc/discovery.ts";

// RPC - Message endpoints
export { MessageEndpoint } from "./rpc/message_endpoint/base.ts";
export {
  MessageEmitter,
  StatelessEmitter,
} from "./rpc/message_endpoint/emitter.ts";
export { StatefulEmitter } from "./rpc/message_endpoint/stateful_emitter.ts";
export {
  MessageListener,
  StatelessListener,
} from "./rpc/message_endpoint/listener.ts";
export { StatefulListener } from "./rpc/message_endpoint/stateful_listener.ts";

// RPC - Definitions
export type {
  CallOptions,
  CallRequestEnvelopeOptions,
  MessageDefinition,
  MessageTransportOptions,
  PeerProtocol,
  ProtocolDefinition,
  ProtocolHandlerContext,
  ProtocolInfo,
  ProtocolLike,
  ProtocolOptions,
  ResolverEntry,
} from "./rpc/definitions/protocol_definitions.ts";
export { Message } from "./rpc/definitions/message_definition.ts";
export { RpcError } from "./rpc/definitions/rpc_error.ts";

// RPC - Wire Format
export {
  decodeHandshakeRequest,
  decodeHandshakeResponse,
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  type HandshakeMatch,
  type HandshakeRequestInit,
  type HandshakeRequestMessage,
  type HandshakeResponseInit,
  type HandshakeResponseMessage,
} from "./rpc/protocol/wire_format/handshake.ts";
export {
  type CallRequestEnvelope,
  type CallRequestInit,
  type CallRequestMessage,
  type CallResponseEnvelope,
  type CallResponseInit,
  type CallResponseMessage,
  decodeCallRequest,
  decodeCallRequestEnvelope,
  type DecodeCallRequestOptions,
  decodeCallResponse,
  decodeCallResponseEnvelope,
  type DecodeCallResponseOptions,
  encodeCallRequest,
  encodeCallResponse,
} from "./rpc/protocol/wire_format/messages.ts";
export {
  decodeFramedMessage,
  type DecodeFramedMessageOptions,
  type DecodeFramedMessageResult,
  frameMessage,
  type FrameMessageOptions,
} from "./rpc/protocol/wire_format/framing.ts";
export type {
  MetadataInit,
  MetadataMap,
  MetadataValue,
} from "./rpc/protocol/wire_format/metadata.ts";

// RPC - Transports
export type {
  BinaryDuplex,
  BinaryDuplexLike,
  BinaryReadable,
  BinaryReadableLike,
  BinaryWritable,
  BinaryWritableLike,
  FetchTransportOptions,
  StatelessTransportFactory,
  WebSocketTransportOptions,
} from "./rpc/protocol/transports/transport_helpers.ts";
export type { InMemoryTransportPair } from "./rpc/protocol/transports/in_memory.ts";
export { createFetchTransport } from "./rpc/protocol/transports/fetch.ts";
export {
  createFetchHandler,
  type FetchHandlerOptions,
} from "./rpc/protocol/transports/fetch_handler.ts";
export {
  createWebSocketDuplex,
  createWebSocketTransport,
} from "./rpc/protocol/transports/websocket.ts";
export {
  createInMemoryTransport,
  createInMemoryTransportPair,
} from "./rpc/protocol/transports/in_memory.ts";
