import {
  assert,
  assertEquals,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { md5FromString } from "../../../internal/crypto/md5.ts";
import { Protocol } from "../../protocol_core.ts";
import { PeerProtocols, readPeerProtocol } from "../peer_protocols.ts";

describe("readPeerProtocol", () => {
  const text = Protocol.create({ protocol: "P" }).toString();

  it("makes the protocol that the hash is for", () => {
    const protocol = readPeerProtocol(
      text,
      md5FromString(text),
      Protocol.create,
    );
    assertEquals(protocol.toString(), text);
  });

  it("accepts a text in another style than our own", () => {
    const styled = JSON.stringify({ doc: "é", ...JSON.parse(text) }, null, 2);
    const hash = md5FromString(styled);
    assertEquals(
      readPeerProtocol(styled, hash, Protocol.create).getName(),
      "P",
    );
  });

  it("refuses a protocol with the hash of another one", () => {
    assertThrows(
      () => readPeerProtocol(text, md5FromString("{}"), Protocol.create),
      Error,
      "The protocol does not match its hash.",
    );
  });

  it("refuses a protocol that is too long, but not one that just fits", () => {
    const fits = text + " ".repeat(1024 * 1024 - text.length);
    const hash = md5FromString(fits);
    assertEquals(readPeerProtocol(fits, hash, Protocol.create).getName(), "P");
    assertThrows(
      () => readPeerProtocol(fits + " ", hash, Protocol.create),
      Error,
      "The protocol is too long: 1048577 characters (max: 1048576).",
    );
  });
});

describe("PeerProtocols", () => {
  const protocol = Protocol.create({ protocol: "P" });

  function create(limit: number) {
    const made: string[] = [];
    const peers = new PeerProtocols((name) => {
      made.push(name);
      if (name === "bad") {
        throw new Error("not compatible");
      }
      return {};
    }, limit);
    return { made, peers };
  }

  it("makes the resolvers of a message once, when it is used", () => {
    const { made, peers } = create(1);
    assertEquals(peers.getResolvers("a", "m"), undefined);
    peers.add("a", protocol);
    assertEquals(made, []);
    const resolvers = peers.getResolvers("a", "m");
    assert(resolvers);
    assertThrows(() => peers.getResolvers("a", "bad"), Error, "not compatible");
    assertStrictEquals(peers.getResolvers("a", "m"), resolvers);
    assertEquals(made, ["m", "bad"]);
  });

  it("keeps what it has when a protocol is added again", () => {
    const { peers } = create(1);
    peers.add("a", protocol);
    const resolvers = peers.getResolvers("a", "m");
    peers.add("a", protocol);
    assertStrictEquals(peers.getResolvers("a", "m"), resolvers);
  });

  it("forgets the protocol that was not used for the longest time", () => {
    const { peers } = create(2);
    peers.add("a", protocol);
    peers.add("b", protocol);
    peers.getResolvers("a", "m");
    peers.add("c", protocol);
    assertEquals(["a", "b", "c"].map((key) => peers.has(key)), [
      true,
      false,
      true,
    ]);
  });
});
