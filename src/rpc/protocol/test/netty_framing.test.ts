import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { frameNettyMessage, NettyAssembler } from "../netty_framing.ts";

/** Makes bytes of ints, which are numbers, and of single bytes. */
function bytes(...parts: (number | number[])[]): Uint8Array {
  return Uint8Array.from(parts.flatMap((part) => {
    if (typeof part !== "number") {
      return part;
    }
    return [...new Uint8Array(Int32Array.of(part).buffer)].reverse();
  }));
}

function parse(text: string): Uint8Array {
  return Uint8Array.from(text.match(/../g)!, (hex) => parseInt(hex, 16));
}

describe("frameNettyMessage", () => {
  it("sends the serial, and the message as one frame", () => {
    for (const serial of [0, 7, 0xffff, -2]) {
      assertEquals(
        frameNettyMessage(Uint8Array.of(8, 9), serial),
        bytes(serial, 1, 2, [8, 9]),
      );
    }
    assertEquals(frameNettyMessage(new Uint8Array(0), 1), bytes(1, 1, 0));
  });
});

describe("NettyAssembler", () => {
  it("reads messages, however they are split into chunks", () => {
    const data = bytes(
      ...[1, 1, 3, [1, 2, 3]],
      // More than one frame, and some without data.
      ...[-2, 4, 0, 1, [4], 2, [5, 6], 0],
      ...[3, 1, 0],
      ...[4, 0],
      ...[5, 1, 1, [7]],
    );
    const expected = [
      { payload: Uint8Array.of(1, 2, 3), serial: 1 },
      { payload: Uint8Array.of(4, 5, 6), serial: -2 },
      { payload: new Uint8Array(0), serial: 3 },
      { payload: new Uint8Array(0), serial: 4 },
      { payload: Uint8Array.of(7), serial: 5 },
    ];
    for (let size = 1; size <= data.length; size++) {
      const assembler = new NettyAssembler();
      const messages = [];
      for (let i = 0; i < data.length; i += size) {
        messages.push(...assembler.push(data.subarray(i, i + size)));
      }
      assertEquals(messages, expected);
      assert(!assembler.isPending);
    }
  });

  it("reads what avsc and Java send", () => {
    // Recorded from the first call, which is `m("hi")`, to a new connection.
    const avscHash = "6710d33b3d17fc26be2b7edab857484c";
    const javaHash = "bdfe001bc4853c87a3bcc6b31886fa88";
    const assembler = new NettyAssembler();
    assertEquals(
      assembler.push(parse(
        // avsc does the handshake with a call without a name.
        `000000000000000200000022${avscHash}00${avscHash}00000000020000` +
          "00000001000000010000000600026d046869",
      )),
      [
        { payload: parse(`${avscHash}00${avscHash}000000`), serial: 0 },
        { payload: parse("00026d046869"), serial: 1 },
      ],
    );
    // Java does it with the call, and has another frame for the parameters.
    const start = `${javaHash}00${javaHash}020002086a636c6904686900026d`;
    assertEquals(
      assembler.push(
        parse(`00000001000000020000002f${start}00000003046869`),
      ),
      [{ payload: parse(`${start}046869`), serial: 1 }],
    );
    assert(!assembler.isPending);
  });

  it("knows whether a message has begun, and its size", () => {
    const data = bytes(1, 2, 2, [1, 2], 3, [3, 4, 5]);
    const sizes = [
      // The header of the message, and that of the first frame.
      ...[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2],
      // All of the frame counts, and then the next header does not.
      ...[2, 2, 2, 2, 2, 5],
      ...[5, 5, 0],
    ];
    const assembler = new NettyAssembler();
    assert(!assembler.isPending);
    data.forEach((byte, i) => {
      assembler.push(Uint8Array.of(byte));
      assertEquals(assembler.pendingSize, sizes[i]);
      assertEquals(assembler.isPending, i < data.length - 1);
    });
  });

  it("counts a frame that did not arrive yet", () => {
    const max = 2 ** 31 - 1;
    const assembler = new NettyAssembler();
    assertEquals(assembler.push(bytes(1, max, max, [1])), []);
    assertEquals(assembler.pendingSize, max);
    // And as many frames without data.
    const other = new NettyAssembler();
    assertEquals(other.push(bytes(1, max, 0, 0, 0)), []);
    assertEquals(other.pendingSize, 0);
    assert(other.isPending);
  });

  it("refuses negative sizes", () => {
    for (const data of [bytes(1, -1), bytes(1, 1, -5)]) {
      assertThrows(
        () => new NettyAssembler().push(data),
        Error,
        "The framing has a negative size",
      );
    }
  });
});
