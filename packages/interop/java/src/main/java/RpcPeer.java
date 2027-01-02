import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import org.apache.avro.AvroRemoteException;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Protocol;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.ipc.HttpTransceiver;
import org.apache.avro.ipc.Server;
import org.apache.avro.ipc.SocketServer;
import org.apache.avro.ipc.SocketTransceiver;
import org.apache.avro.ipc.Transceiver;
import org.apache.avro.ipc.generic.GenericRequestor;
import org.apache.avro.ipc.generic.GenericResponder;
import org.apache.avro.ipc.jetty.HttpServer;
import org.apache.avro.ipc.netty.NettyServer;
import org.apache.avro.ipc.netty.NettyTransceiver;

/**
 * A server or a client of Apache's library for Java. rpc_java.ts starts it, and
 * talks to it with lines of JSON:
 *
 * <pre>
 * RpcPeer serve HTTP|TCP|Netty PORT
 * RpcPeer connect HTTP|TCP|Netty PORT
 * </pre>
 *
 * The first line of the input is the protocol. It ends with its input.
 */
public class RpcPeer {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final PrintStream OUT = new PrintStream(System.out, false, StandardCharsets.UTF_8);
  private static final String HOST = System.getenv().getOrDefault("INTEROP_HOST", "127.0.0.1");

  public static void main(String[] args) throws Exception {
    var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    var protocol = Protocol.parse(in.readLine());
    int port = Integer.parseInt(args[2]);
    if (args[0].equals("serve")) {
      serve(protocol, args[1], port, in);
    } else {
      connect(protocol, args[1], port, in);
    }
    // Some threads of the library do not end.
    System.exit(0);
  }

  /** Writes a line, from any thread. */
  private static void print(ObjectNode line) {
    synchronized (OUT) {
      OUT.println(line);
      OUT.flush();
    }
  }

  private static JsonNode toJson(Schema schema, Object value) throws IOException {
    var bytes = new ByteArrayOutputStream();
    var encoder = EncoderFactory.get().jsonEncoder(schema, bytes);
    new GenericDatumWriter<>(schema).write(value, encoder);
    encoder.flush();
    return JSON.readTree(bytes.toString(StandardCharsets.UTF_8));
  }

  private static void serve(Protocol protocol, String transport, int port, BufferedReader in)
      throws Exception {
    var responder = new Handlers(protocol);
    var address = new InetSocketAddress(HOST, port);
    Server server =
        switch (transport) {
          case "HTTP" -> new HttpServer(responder, HOST, port);
          case "TCP" -> new SocketServer(responder, address);
          default -> new NettyServer(responder, address);
        };
    server.start();
    print(JSON.createObjectNode().put("port", server.getPort()));
    // Each line asks whether all calls so far are printed.
    while (in.readLine() != null) {
      print(JSON.createObjectNode().put("flushed", true));
    }
  }

  /** The handlers that rpc_scenarios.ts describes. */
  private static class Handlers extends GenericResponder {
    Handlers(Protocol protocol) {
      super(protocol);
    }

    @Override
    public Object respond(Protocol.Message message, Object parameters) throws Exception {
      var name = message.getName();
      if (name.equals("unhandled")) {
        throw new AvroRuntimeException("no handler");
      }
      var field = message.getRequest().getFields().get(0);
      var value = ((GenericRecord) parameters).get(field.pos());
      var line = JSON.createObjectNode();
      line.putArray("call").add(name).add(toJson(field.schema(), value));
      print(line);
      switch (name) {
        case "echo":
          var text = ((GenericRecord) value).get("s").toString();
          if (text.equals("bad")) {
            var error = new GenericData.Record(getLocal().getType("n.Bad"));
            error.put("code", 7);
            throw new AvroRemoteException(error);
          }
          if (text.equals("boom")) {
            throw new RuntimeException("secret");
          }
          return value;
        case "all":
          return value;
        case "slow":
          var ms = (Number) value;
          Thread.sleep(ms.longValue());
          return message.getResponse().getType() == Schema.Type.INT
              ? (Object) ms.intValue()
              : (Object) ms.doubleValue();
        case "note":
          return null;
        default:
          throw new AvroRuntimeException("no handler");
      }
    }
  }

  private static void connect(Protocol protocol, String transport, int port, BufferedReader in)
      throws Exception {
    Transceiver transceiver =
        switch (transport) {
          case "HTTP" -> new HttpTransceiver(new URI("http", null, HOST, port, "/", null, null).toURL());
          case "TCP" -> new SocketTransceiver(new InetSocketAddress(HOST, port));
          default -> new NettyTransceiver(new InetSocketAddress(HOST, port));
        };
    var requestor = new GenericRequestor(protocol, transceiver);
    print(JSON.createObjectNode().put("port", port));
    try (var threads = Executors.newCachedThreadPool()) {
      String line;
      while ((line = in.readLine()) != null) {
        var call = JSON.readTree(line);
        threads.execute(() -> print(call(requestor, call)));
      }
    }
    transceiver.close();
  }

  /** Makes a call, and returns the line for its result. */
  private static ObjectNode call(GenericRequestor requestor, JsonNode call) {
    var result = JSON.createObjectNode().put("id", call.get("id").intValue());
    try {
      var name = call.get("message").textValue();
      var message = requestor.getLocal().getMessages().get(name);
      var schema = message.getRequest();
      var decoder = DecoderFactory.get().jsonDecoder(schema, call.get("request").toString());
      var request = new GenericDatumReader<>(schema).read(null, decoder);
      try {
        result.set("value", toJson(message.getResponse(), requestor.request(name, request)));
      } catch (AvroRemoteException error) {
        result.set("error", toJson(message.getErrors(), error.getValue()));
      } catch (AvroRuntimeException error) {
        // What the library makes of an error that is only a text.
        if (error.getClass() != AvroRuntimeException.class || error.getCause() != null) {
          throw error;
        }
        result.putObject("error").put("string", error.getMessage());
      }
    } catch (Exception | AssertionError error) {
      result.put("failure", error.toString());
    }
    return result;
  }
}
