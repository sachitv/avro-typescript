import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../create_type.ts";

/*
 * The Avro specification: "Aliases should be valid names, but this is not
 * required: any string is accepted as an alias."
 */
describe("aliases that are not valid names", () => {
  const schema = {
    type: "record",
    name: "app.User",
    aliases: ["old-app.user-1"],
    fields: [{ name: "id", type: "int", aliases: ["user id"] }],
  };

  it("are accepted and written again", () => {
    const written = createType(schema).toJSON();
    assertEquals(createType(written as typeof schema).toJSON(), written);
  });

  it("are kept as they are", () => {
    const json = createType(schema).toJSON() as typeof schema;
    assertEquals(json.aliases, schema.aliases);
    assertEquals(json.fields[0].aliases, schema.fields[0].aliases);
  });
});
