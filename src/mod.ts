/**
 * Reads and writes Apache Avro data, and calls services over Avro RPC.
 *
 * Types make code for their schema with `new Function`, where the runtime allows
 * it, as that is faster. Import `@sachitv/avro-typescript/no-codegen` instead to
 * leave that out completely.
 *
 * @module
 */

import { registerCodegen } from "./schemas/codegen/codegen.ts";
import { FunctionCodegen } from "./schemas/codegen/function_codegen.ts";

export * from "./mod_no_codegen.ts";

registerCodegen(new FunctionCodegen());
