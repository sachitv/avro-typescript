import type {
  PeerProtocol,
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

type CreateResolvers = (
  messageName: string,
  peer: ProtocolLike,
) => ResolverEntry;

/** A protocol of a peer, and how to read its messages. */
class Peer implements PeerProtocol {
  /** The length of the protocol's text. */
  readonly length: number;
  readonly #protocol: ProtocolLike;
  readonly #createResolvers: CreateResolvers;
  readonly #resolvers = new Map<string, ResolverEntry>();

  constructor(protocol: ProtocolLike, createResolvers: CreateResolvers) {
    this.length = protocol.toString().length;
    this.#protocol = protocol;
    this.#createResolvers = createResolvers;
  }

  isOneWay(messageName: string): boolean {
    return this.#protocol.getMessage(messageName)?.oneWay ?? false;
  }

  getResolvers(messageName: string): ResolverEntry {
    let resolvers = this.#resolvers.get(messageName);
    if (!resolvers) {
      resolvers = this.#createResolvers(messageName, this.#protocol);
      this.#resolvers.set(messageName, resolvers);
    }
    return resolvers;
  }
}

/**
 * Remembers the protocols of peers by their hash, and how to read their
 * messages.
 */
export class PeerProtocols {
  /** With the one that was used last at the end. */
  readonly #peers = new Map<string, Peer>();
  readonly #createResolvers: CreateResolvers;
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
    createResolvers: CreateResolvers,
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
    const added = new Peer(protocol, this.#createResolvers);
    this.#length += added.length;
    for (const [oldest, peer] of this.#peers) {
      if (this.#peers.size < this.#limit && this.#length <= this.#maxLength) {
        break;
      }
      this.#peers.delete(oldest);
      this.#length -= peer.length;
    }
    this.#peers.set(hashKey, added);
  }

  /**
   * Returns the protocol with this hash. It keeps working when it is forgotten.
   * @returns The protocol, or undefined if it is not known.
   */
  get(hashKey: string): PeerProtocol | undefined {
    const peer = this.#peers.get(hashKey);
    if (peer) {
      this.#peers.delete(hashKey);
      this.#peers.set(hashKey, peer);
    }
    return peer;
  }
}
