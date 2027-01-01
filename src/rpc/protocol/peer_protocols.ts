import type {
  ProtocolDefinition,
  ProtocolFactory,
  ProtocolLike,
  ResolverEntry,
} from "../definitions/protocol_definitions.ts";
import { md5FromString } from "../../internal/crypto/md5.ts";
import { bytesEqual } from "./protocol_helpers.ts";

/** The length of the longest protocol text that is accepted from a peer. */
const MAX_PROTOCOL_LENGTH = 1024 * 1024;

/**
 * Reads the protocol that a peer sent in a handshake.
 * @param text The JSON text of the protocol.
 * @param hash The hash that the peer sent with it.
 * @param factory Makes a protocol from its definition.
 * @returns The protocol.
 * @throws Error when the text is not a protocol, or is not what the hash is for.
 */
export function readPeerProtocol(
  text: string,
  hash: Uint8Array,
  factory: ProtocolFactory,
): ProtocolLike {
  if (text.length > MAX_PROTOCOL_LENGTH) {
    throw new Error(
      `The protocol is too long: ${text.length} characters (max: ${MAX_PROTOCOL_LENGTH}).`,
    );
  }
  // The protocol is remembered by its hash. With a wrong one, a peer could
  // decide how the data of another peer is read.
  if (!bytesEqual(md5FromString(text), hash)) {
    throw new Error("The protocol does not match its hash.");
  }
  return factory(JSON.parse(text) as ProtocolDefinition);
}

interface Peer {
  protocol: ProtocolLike;
  /** The length of its text. */
  length: number;
  resolvers: Map<string, ResolverEntry>;
}

/**
 * Remembers the protocols of peers by their hash, and how to read their
 * messages.
 */
export class PeerProtocols {
  /** With the one that was used last at the end. */
  readonly #peers = new Map<string, Peer>();
  readonly #createResolvers: (
    messageName: string,
    peer: ProtocolLike,
  ) => ResolverEntry;
  readonly #limit: number;
  readonly #maxLength: number;
  /** The length of all texts together. */
  #length = 0;

  /**
   * Creates an empty cache.
   * @param createResolvers Makes the resolvers for a message. It is only called
   * for a message that is used, so the others do not have to be compatible.
   * @param limit How many protocols to remember. The one that has not been used
   * for the longest time is forgotten first. There is no limit by default.
   * @param maxLength How many characters their texts can have together. The one
   * that was added last is always kept.
   */
  constructor(
    createResolvers: (messageName: string, peer: ProtocolLike) => ResolverEntry,
    limit = Infinity,
    maxLength = Infinity,
  ) {
    this.#createResolvers = createResolvers;
    this.#limit = limit;
    this.#maxLength = maxLength;
  }

  /** Whether the protocol with this hash is known. */
  has(hashKey: string): boolean {
    return this.#peers.has(hashKey);
  }

  /** Remembers a protocol, unless it is known. */
  add(hashKey: string, protocol: ProtocolLike): void {
    if (this.#peers.has(hashKey)) {
      return;
    }
    const { length } = protocol.toString();
    this.#length += length;
    for (const [oldest, peer] of this.#peers) {
      if (this.#peers.size < this.#limit && this.#length <= this.#maxLength) {
        break;
      }
      this.#peers.delete(oldest);
      this.#length -= peer.length;
    }
    this.#peers.set(hashKey, { protocol, length, resolvers: new Map() });
  }

  /**
   * Returns the resolvers for a message of a peer.
   * @returns The resolvers, or undefined if the peer's protocol is not known.
   * @throws Error when the peer's message does not exist or is not compatible.
   */
  getResolvers(
    hashKey: string,
    messageName: string,
  ): ResolverEntry | undefined {
    const peer = this.#peers.get(hashKey);
    if (!peer) {
      return undefined;
    }
    this.#peers.delete(hashKey);
    this.#peers.set(hashKey, peer);
    let resolvers = peer.resolvers.get(messageName);
    if (!resolvers) {
      resolvers = this.#createResolvers(messageName, peer.protocol);
      peer.resolvers.set(messageName, resolvers);
    }
    return resolvers;
  }
}
