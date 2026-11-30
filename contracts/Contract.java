import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.util.List;

public class Contract {
  record OldEvent(
      @JsonProperty("event_id") String eventId,
      @JsonProperty("order_id") String orderId,
      String status,
      @JsonProperty("schema_version") int schemaVersion) {}

  record NewEvent(
      @JsonProperty("event_id") String eventId,
      @JsonProperty("order_id") String orderId,
      String status,
      @JsonProperty("schema_version") int schemaVersion,
      String source) {}

  public static void main(String[] args) throws Exception {
    if (args.length != 2 || (!args[0].equals("old") && !args[0].equals("new"))) {
      throw new IllegalArgumentException("old|new file.json");
    }
    var json =
        new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    JsonNode node = json.readTree(Path.of(args[1]).toFile());
    for (String field : List.of("event_id", "order_id", "status")) {
      if (!node.path(field).isTextual() || node.path(field).asText().isEmpty()) {
        throw new IllegalArgumentException("required field missing");
      }
    }
    if (!node.path("schema_version").isIntegralNumber()
        || !node.path("schema_version").canConvertToInt()
        || node.path("schema_version").asInt() < 1
        || node.path("schema_version").asInt() > 2) {
      throw new IllegalArgumentException("unsupported schema_version");
    }
    if (!List.of("created", "paid").contains(node.path("status").asText())) {
      throw new IllegalArgumentException("unknown status");
    }
    if (args[0].equals("old")) {
      // Старый тип не содержит source, настройка декодера разрешает лишнее поле
      OldEvent event = json.treeToValue(node, OldEvent.class);
      System.out.println("accepted " + event.eventId() + " " + event.status());
    } else {
      if (node.has("source") && !node.path("source").isTextual()) {
        throw new IllegalArgumentException("source must be a string");
      }
      NewEvent event = json.treeToValue(node, NewEvent.class);
      String source =
          event.source() == null || event.source().isEmpty() ? "unknown" : event.source();
      System.out.println(
          "accepted " + event.eventId() + " " + event.status() + " source=" + source);
    }
  }
}
