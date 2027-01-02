import { AvroContainerError, AvroReader } from "@sachitv/avro-typescript";

const notAvro = new TextEncoder().encode("id,name\n1,Ada\n");
const reader = AvroReader.fromBuffer(notAvro);

try {
  for await (const record of reader.iterRecords()) {
    console.log(record);
  }
} catch (error) {
  if (!(error instanceof AvroContainerError)) {
    throw error;
  }
  console.log(error.name);
  console.log(error.message);
} finally {
  await reader.close();
}
