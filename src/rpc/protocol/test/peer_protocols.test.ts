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

  function create(limit: number, maxLength?: number) {
    const made: string[] = [];
    const peers = new PeerProtocols(
      (name) => {
        made.push(name);
        if (name === "bad") {
          throw new Error("not compatible");
        }
        return {};
      },
      limit,
      maxLength,
    );
    return { made, peers };
  }

  it("makes the resolvers of a message once, when it is used", () => {
    const { made, peers } = create(1);
    assertEquals(peers.get("a"), undefined);
    peers.add("a", protocol);
    assertEquals(made, []);
    const resolvers = peers.get("a")!.getResolvers("m");
    assert(resolvers);
    assertThrows(
      () => peers.get("a")!.getResolvers("bad"),
      Error,
      "not compatible",
    );
    assertStrictEquals(peers.get("a")!.getResolvers("m"), resolvers);
    assertEquals(made, ["m", "bad"]);
  });

  it("keeps what it has when a protocol is added again", () => {
    const { peers } = create(1);
    peers.add("a", protocol);
    const resolvers = peers.get("a")!.getResolvers("m");
    peers.add("a", protocol);
    assertStrictEquals(peers.get("a")!.getResolvers("m"), resolvers);
  });

  it("knows which messages are one-way for the peer", () => {
    const { peers } = create(1);
    peers.add(
      "a",
      Protocol.create({
        protocol: "P",
        messages: {
          notify: { request: [], response: "null", "one-way": true },
          ask: { request: [], response: "null" },
        },
      }),
    );
    const peer = peers.get("a")!;
    assertEquals(["notify", "ask", "unknown"].map((m) => peer.isOneWay(m)), [
      true,
      false,
      false,
    ]);
  });

  it("forgets the protocol that was not used for the longest time", () => {
    const { peers } = create(2);
    peers.add("a", protocol);
    peers.add("b", protocol);
    peers.get("a")!.getResolvers("m");
    peers.add("c", protocol);
    assertEquals(["a", "b", "c"].map((key) => peers.has(key)), [
      true,
      false,
      true,
    ]);
  });

  it("forgets as many protocols as needed for the length of a new one", () => {
    const named = (name: string) => Protocol.create({ protocol: name });
    const { length } = named("P").toString();
    const { peers } = create(10, 3 * length);
    const known = () => ["a", "b", "c", "d", "e"].filter((k) => peers.has(k));
    for (const key of ["a", "b", "c"]) {
      peers.add(key, named("P"));
      // It does not count twice.
      peers.add(key, named("P"));
    }
    assertEquals(known(), ["a", "b", "c"]);
    peers.add("d", named("P".repeat(length + 1)));
    assertEquals(known(), ["c", "d"]);
    // Longer than all of them can be.
    peers.add("e", named("P".repeat(4 * length)));
    assertEquals(known(), ["e"]);
    peers.add("a", named("P"));
    assertEquals(known(), ["a"]);
  });
});
