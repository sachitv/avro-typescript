import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.avro.Schema;
import org.apache.avro.SchemaNormalization;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryData;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

/**
 * Writes and reads the cases of serialization_java.ts with Apache's library.
 * Each line of its input is a case as JSON, and each line of its output what it
 * makes of that. serialization/generate.ts describes the form of the values.
 */
public class SerializationPeer {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;
  private static final HexFormat HEX = HexFormat.of();

  /** Something that can fail, which is then its result. */
  private interface Step {
    JsonNode run() throws Exception;
  }

  public static void main(String[] args) throws Exception {
    var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    var out = new PrintStream(System.out, false, StandardCharsets.UTF_8);
    String line;
    while ((line = in.readLine()) != null) {
      var test = JSON.readTree(line);
      out.println(attempt(() -> run(test)));
      out.flush();
    }
  }

  private static JsonNode attempt(Step step) {
    try {
      return step.run();
    } catch (Exception | StackOverflowError error) {
      return JSON.createObjectNode().put("error", error.toString());
    }
  }

  private static ObjectNode run(JsonNode test) throws IOException {
    var schema = parse(test.get("schema"));
    List<Object> values = new ArrayList<>();
    for (var value : test.get("values")) {
      values.add(build(schema, value));
    }
    var result = JSON.createObjectNode();
    result.put("canonical", SchemaNormalization.toParsingForm(schema));
    result.set(
        "canonicalOfOutput",
        attempt(() -> NODES.textNode(SchemaNormalization.toParsingForm(parse(test.get("output"))))));

    var encoded = result.putArray("encoded");
    var inBlocks = result.putArray("inBlocks");
    for (var value : values) {
      encoded.add(HEX.formatHex(encode(schema, value, false)));
      inBlocks.add(HEX.formatHex(encode(schema, value, true)));
    }
    var decoded = result.putArray("decoded");
    for (var bytes : test.get("encoded")) {
      decoded.add(attempt(() -> dump(schema, decode(schema, schema, bytes))));
    }
    var order = result.putArray("order");
    var comparable = test.get("comparable");
    for (int i = 0; i + 1 < comparable.size(); i++) {
      var a = encode(schema, build(schema, comparable.get(i)), false);
      var b = encode(schema, build(schema, comparable.get(i + 1)), false);
      order.add(
          attempt(
              () ->
                  NODES.numberNode(
                      Integer.signum(
                          BinaryData.compare(a, 0, a.length, b, 0, b.length, schema)))));
    }

    var files = result.putObject("files");
    var fileValues = result.putObject("fileValues");
    for (var codecs = test.get("files").fieldNames(); codecs.hasNext(); ) {
      var codec = codecs.next();
      files.put(codec, writeFile(schema, values, codec));
      fileValues.set(codec, attempt(() -> readFile(test.get("files").get(codec).binaryValue())));
    }

    result.set("resolved", attempt(() -> resolve(schema, test)));
    return result;
  }

  private static Schema parse(JsonNode schema) {
    return new Schema.Parser().parse(schema.toString());
  }

  /** Reads the data with the other schema. Each value can fail on its own. */
  private static ArrayNode resolve(Schema writer, JsonNode test) {
    var reader = parse(test.get("reader"));
    var resolved = JSON.createArrayNode();
    for (var bytes : test.get("encoded")) {
      resolved.add(attempt(() -> dump(reader, decode(writer, reader, bytes))));
    }
    return resolved;
  }

  private static byte[] encode(Schema schema, Object value, boolean inBlocks) throws IOException {
    var bytes = new ByteArrayOutputStream();
    // Small blocks, so that many arrays and maps have several.
    var factory = new EncoderFactory().configureBlockSize(64);
    var encoder =
        inBlocks ? factory.blockingBinaryEncoder(bytes, null) : factory.directBinaryEncoder(bytes, null);
    new GenericDatumWriter<>(schema).write(value, encoder);
    encoder.flush();
    return bytes.toByteArray();
  }

  private static Object decode(Schema writer, Schema reader, JsonNode hex) throws IOException {
    var decoder = DecoderFactory.get().binaryDecoder(HEX.parseHex(hex.textValue()), null);
    var value = new GenericDatumReader<>(writer, reader).read(null, decoder);
    if (!decoder.isEnd()) {
      throw new IOException("There is data after the value.");
    }
    return value;
  }

  private static byte[] writeFile(Schema schema, List<Object> values, String codec)
      throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var writer = new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
      writer.setCodec(CodecFactory.fromString(codec));
      writer.setSyncInterval(100);
      writer.create(schema, bytes);
      for (var value : values) {
        writer.append(value);
      }
    }
    return bytes.toByteArray();
  }

  private static ArrayNode readFile(byte[] file) throws IOException {
    var values = JSON.createArrayNode();
    try (var reader =
        new DataFileReader<>(new SeekableByteArrayInput(file), new GenericDatumReader<>())) {
      for (var value : reader) {
        values.add(dump(reader.getSchema(), value));
      }
    }
    return values;
  }

  /** Creates the value that Java has for a plain one. */
  private static Object build(Schema schema, JsonNode plain) {
    switch (schema.getType()) {
      case NULL:
        return null;
      case BOOLEAN:
        return plain.booleanValue();
      case INT:
        return plain.intValue();
      case LONG:
        return Long.parseLong(plain.textValue());
      case FLOAT:
        return Float.intBitsToFloat(Integer.parseUnsignedInt(plain.textValue(), 16));
      case DOUBLE:
        return Double.longBitsToDouble(Long.parseUnsignedLong(plain.textValue(), 16));
      case BYTES:
        return ByteBuffer.wrap(HEX.parseHex(plain.textValue()));
      case FIXED:
        return new GenericData.Fixed(schema, HEX.parseHex(plain.textValue()));
      case STRING:
        return plain.textValue();
      case ENUM:
        return new GenericData.EnumSymbol(schema, plain.textValue());
      case ARRAY:
        var array = new GenericData.Array<Object>(plain.size(), schema);
        for (var item : plain) {
          array.add(build(schema.getElementType(), item));
        }
        return array;
      case MAP:
        var map = new LinkedHashMap<String, Object>();
        for (var entry : plain) {
          map.put(entry.get(0).textValue(), build(schema.getValueType(), entry.get(1)));
        }
        return map;
      case RECORD:
        var record = new GenericData.Record(schema);
        for (var field : schema.getFields()) {
          record.put(field.pos(), build(field.schema(), plain.get(field.pos())));
        }
        return record;
      case UNION:
        return build(schema.getTypes().get(plain.get(0).intValue()), plain.get(1));
    }
    throw new IllegalArgumentException(schema.toString());
  }

  /** Creates the plain value for one that Java has read. */
  private static JsonNode dump(Schema schema, Object value) {
    switch (schema.getType()) {
      case NULL:
        return NODES.nullNode();
      case BOOLEAN:
        return NODES.booleanNode((Boolean) value);
      case INT:
        return NODES.numberNode((Integer) value);
      case LONG:
        return NODES.textNode(Long.toString((Long) value));
      case FLOAT:
        return NODES.textNode(HEX.toHexDigits(Float.floatToIntBits((Float) value)));
      case DOUBLE:
        return NODES.textNode(HEX.toHexDigits(Double.doubleToLongBits((Double) value)));
      case BYTES:
        var buffer = ((ByteBuffer) value).duplicate();
        var bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return NODES.textNode(HEX.formatHex(bytes));
      case FIXED:
        return NODES.textNode(HEX.formatHex(((GenericData.Fixed) value).bytes()));
      case STRING:
      case ENUM:
        return NODES.textNode(value.toString());
      case ARRAY:
        var array = JSON.createArrayNode();
        for (var item : (Collection<?>) value) {
          array.add(dump(schema.getElementType(), item));
        }
        return array;
      case MAP:
        var entries =
            new TreeMap<byte[], ArrayNode>(Arrays::compareUnsigned);
        for (var entry : ((Map<?, ?>) value).entrySet()) {
          var key = entry.getKey().toString();
          entries.put(
              key.getBytes(StandardCharsets.UTF_8),
              JSON.createArrayNode().add(key).add(dump(schema.getValueType(), entry.getValue())));
        }
        return JSON.createArrayNode().addAll(entries.values());
      case RECORD:
        var record = JSON.createArrayNode();
        for (var field : schema.getFields()) {
          record.add(dump(field.schema(), ((GenericRecord) value).get(field.pos())));
        }
        return record;
      case UNION:
        int index = GenericData.get().resolveUnion(schema, value);
        return JSON.createArrayNode().add(index).add(dump(schema.getTypes().get(index), value));
    }
    throw new IllegalArgumentException(schema.toString());
  }
}
