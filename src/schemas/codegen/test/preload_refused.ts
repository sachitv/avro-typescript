/**
 * Loaded before the tests by `deno task test:codegen:refused`, which has V8
 * refuse `new Function`. Turns code generation on, as it is for users of the
 * main entry point, and fails if V8 allows it after all: the tests would pass
 * then too, but without testing this.
 *
 * @module
 */
import { assertInstanceOf, assertThrows } from "@std/assert";
import "../../../mod.ts";
import { getCodegen } from "../codegen.ts";
import { FunctionCodegen } from "../function_codegen.ts";

assertInstanceOf(getCodegen(), FunctionCodegen);
assertThrows(() => new Function(""), EvalError);
