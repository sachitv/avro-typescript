import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { doubleAt, floatAt } from "../float_decoding.ts";

/**
 * The bits of a double, which also tell -0 from 0 and one NaN from another.
 *
 * The quiet bit of a NaN is always set. JavaScript does not say what happens to
 * it: DataView alone keeps it or sets it, depending on when V8 optimises the
 * code. Without this, the tests below failed 68 of 440 times on a busy computer,
 * and the library was not the cause. All other bits are still compared.
 */
function doubleBits(value: number): bigint {
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, value);
  const bits = view.getBigUint64(0);
  return Number.isNaN(value) ? bits | 1n << 51n : bits;
}

/** The bits of a float. See {@link doubleBits}. */
function floatBits(value: number): number {
  const view = new DataView(new ArrayBuffer(4));
  view.setFloat32(0, value);
  const bits = view.getUint32(0);
  return Number.isNaN(value) ? (bits | 1 << 22) >>> 0 : bits;
}

describe("doubleAt", () => {
  const view = new DataView(new ArrayBuffer(8));
  const bytes = new Uint8Array(view.buffer);

  it("decodes known values", () => {
    for (
      const value of [
        0,
        -0,
        1,
        -1,
        0.1,
        -123.456789,
        Math.PI,
        Number.MAX_SAFE_INTEGER,
        Number.EPSILON,
        Number.MIN_VALUE,
        -Number.MIN_VALUE,
        2.2250738585072014e-308, // The smallest normal double.
        2.225073858507201e-308, // The largest subnormal one.
        Number.MAX_VALUE,
        -Number.MAX_VALUE,
        Infinity,
        -Infinity,
        NaN,
      ]
    ) {
      view.setFloat64(0, value, true);
      // Object.is is what tells 0 from -0 here.
      assertEquals(Object.is(doubleAt(bytes, 0), value), true, `${value}`);
    }
  });

  it("gives the same bits as DataView for every sign and exponent", () => {
    for (let top = 0; top < 2 * 2048; top++) {
      for (
        const [high, low] of [
          [0, 0],
          [0, 1],
          [0, 0x80000000],
          [0x80000, 0],
          [0x80000, 1],
          [0x5a5a5, 0xa5a5a5a5],
          [0xfffff, 0xffffffff],
        ]
      ) {
        view.setUint32(4, top * 2 ** 20 + high, true);
        view.setUint32(0, low, true);
        assertEquals(
          doubleBits(doubleAt(bytes, 0)),
          doubleBits(view.getFloat64(0, true)),
          `bytes ${bytes}`,
        );
      }
    }
  });

  it("reads at a position in a view that starts inside its buffer", () => {
    for (const value of [-2.5, NaN, Infinity]) {
      const whole = new Uint8Array(32).fill(0xff);
      new DataView(whole.buffer).setFloat64(8, value, true);
      const before = whole.slice();
      assertEquals(doubleAt(whole.subarray(5), 3), value);
      assertEquals(whole, before);
    }
  });
});

describe("floatAt", () => {
  const view = new DataView(new ArrayBuffer(4));
  const bytes = new Uint8Array(view.buffer);

  it("decodes known values", () => {
    for (
      const value of [
        0,
        -0,
        1,
        -1,
        0.5,
        -2.5,
        Math.fround(0.1),
        2 ** 24 - 1,
        2 ** -149, // The smallest float.
        -(2 ** -149),
        2 ** -126, // The smallest normal one.
        2 ** -126 - 2 ** -149, // The largest subnormal one.
        (2 - 2 ** -23) * 2 ** 127, // The largest one.
        Infinity,
        -Infinity,
        NaN,
      ]
    ) {
      view.setFloat32(0, value, true);
      assertEquals(Object.is(floatAt(bytes, 0), value), true, `${value}`);
    }
  });

  it("gives the same bits as DataView for every sign and exponent", () => {
    for (let top = 0; top < 2 * 256; top++) {
      for (
        const fraction of [0, 1, 0x400000, 0x400001, 0x5a5a5a, 0x7fffff]
      ) {
        view.setUint32(0, top * 2 ** 23 + fraction, true);
        assertEquals(
          floatBits(floatAt(bytes, 0)),
          floatBits(view.getFloat32(0, true)),
          `bytes ${bytes}`,
        );
      }
    }
  });

  it("reads at a position in a view that starts inside its buffer", () => {
    for (const value of [-2.5, NaN, Infinity]) {
      const whole = new Uint8Array(16).fill(0xff);
      new DataView(whole.buffer).setFloat32(8, value, true);
      const before = whole.slice();
      assertEquals(floatAt(whole.subarray(5), 3), value);
      assertEquals(whole, before);
    }
  });
});
