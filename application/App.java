import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

public class App {
  @com.fasterxml.jackson.annotation.JsonInclude(
      com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
  record Event(
      @com.fasterxml.jackson.annotation.JsonProperty("event_id") String eventId,
      @com.fasterxml.jackson.annotation.JsonProperty("order_id") String orderId,
      String status,
      @com.fasterxml.jackson.annotation.JsonProperty("schema_version") int schemaVersion,
      @com.fasterxml.jackson.annotation.JsonProperty("correlation_id") String correlationId,
      @com.fasterxml.jackson.annotation.JsonProperty("causation_id") String causationId) {
    Event(String eventId, String orderId, String status, int schemaVersion) {
      this(
          eventId,
          orderId,
          status,
          schemaVersion,
          "1".equals(System.getenv("KAFKA_TRACE"))
              ? env("CORRELATION_ID", "operation-" + orderId)
              : null,
          "1".equals(System.getenv("KAFKA_TRACE"))
              ? env("CAUSATION_ID", "command-" + eventId)
              : null);
    }
  }

  static void trace(String role, Event event, String outcome, long started) throws Exception {
    if (!"1".equals(System.getenv("KAFKA_TRACE"))) return;
    var entry = new java.util.LinkedHashMap<String, Object>();
    entry.put("role", role);
    entry.put("event_id", event.eventId());
    entry.put("correlation_id", event.correlationId());
    entry.put("causation_id", event.causationId());
    entry.put("attempt_id", java.util.UUID.randomUUID().toString());
    entry.put("outcome", outcome);
    entry.put("duration_ms", (System.nanoTime() - started) / 1_000_000);
    System.err.println(JSON.writeValueAsString(entry));
  }

  static final ObjectMapper JSON = new ObjectMapper();
  static final String TOPIC = env("KAFKA_TOPIC", "application-orders");
  static final String BROKER = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");

  static String env(String name, String fallback) {
    return System.getenv().getOrDefault(name, fallback);
  }

  static Connection database() throws Exception {
    String url = env("DATABASE_URL", "postgresql://lesson:lesson@localhost:25432/orders");
    var uri = java.net.URI.create(url);
    String[] credentials = uri.getUserInfo().split(":", 2);
    String jdbc = "jdbc:postgresql://" + uri.getHost() + ":" + uri.getPort() + uri.getPath();
    return DriverManager.getConnection(jdbc, credentials[0], credentials[1]);
  }

  static PreparedStatement statement(Connection db, String sql, Object... args) throws Exception {
    PreparedStatement statement = db.prepareStatement(sql);
    for (int i = 0; i < args.length; i++) statement.setObject(i + 1, args[i]);
    return statement;
  }

  static void publish(KafkaProducer<String, String> producer, String payload) throws Exception {
    long started = System.nanoTime();
    Event event = JSON.readValue(payload, Event.class);
    producer.send(new ProducerRecord<>(TOPIC, 0, event.orderId(), payload)).get();
    System.out.println("published " + event.eventId());
    trace(
        "relay".equals(System.getProperty("lesson.command")) ? "relay" : "producer",
        event,
        "published",
        started);
  }

  static boolean apply(Connection db, Event event, String mode) throws Exception {
    db.setAutoCommit(false);
    try {
      int inserted;
      try (var insert =
          statement(
              db,
              "INSERT INTO processed_events(event_id) VALUES (?) ON CONFLICT DO NOTHING",
              event.eventId())) {
        inserted = insert.executeUpdate();
      }
      if (mode.equals("fail"))
        throw new IllegalStateException("processing failed; transaction rolled back");
      if (inserted == 1) {
        try (var update =
            statement(
                db,
                "INSERT INTO order_results VALUES (?,?,1) ON CONFLICT (order_id) DO UPDATE "
                    + "SET status=EXCLUDED.status, applied_count=order_results.applied_count+1",
                event.orderId(),
                event.status())) {
          update.executeUpdate();
        }
      }
      db.commit();
      return inserted == 1;
    } catch (Exception error) {
      db.rollback();
      throw error;
    }
  }

  static void consume(int count, String mode, boolean readOnly) throws Exception {
    Properties properties = new Properties();
    properties.put("bootstrap.servers", BROKER);
    properties.put("group.id", env("KAFKA_GROUP", "application-reader"));
    properties.put("enable.auto.commit", "false");
    properties.put("session.timeout.ms", "6000");
    properties.put("heartbeat.interval.ms", "2000");
    properties.put("auto.offset.reset", "earliest");
    properties.put("max.poll.records", "1");
    properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    properties.put(
        "value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
    try (var consumer = new KafkaConsumer<String, String>(properties);
        var db = readOnly ? null : database()) {
      if (readOnly) {
        var partition = new TopicPartition(TOPIC, 0);
        consumer.assign(List.of(partition));
        consumer.seekToBeginning(List.of(partition));
      } else {
        consumer.subscribe(List.of(TOPIC));
      }
      long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
      int processed = 0;
      while (processed < count && System.nanoTime() < deadline) {
        for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
          if (readOnly) {
            System.out.println(record.value());
          } else {
            Event event = JSON.readValue(record.value(), Event.class);
            if (event.schemaVersion() != 1)
              throw new IllegalArgumentException("unsupported schema_version");
            long started = System.nanoTime();
            boolean applied;
            try {
              applied = apply(db, event, mode);
            } catch (Exception error) {
              trace("consumer", event, "failed", started);
              throw error;
            }
            System.out.printf(
                "%s %s offset=%d%n",
                applied ? "applied" : "duplicate", event.eventId(), record.offset());
            trace("consumer", event, applied ? "applied" : "duplicate", started);
            // halt пропускает close и commit Kafka, имитируя аварийный выход
            if (mode.equals("crash")) Runtime.getRuntime().halt(23);
            var partition = new TopicPartition(record.topic(), record.partition());
            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
          }
          processed++;
        }
      }
      if (processed != count) throw new IllegalStateException("read deadline exceeded");
    }
  }

  public static void main(String[] args) throws Exception {
    String command = args[0];
    System.setProperty("lesson.command", command);
    if (command.equals("consume") || command.equals("read")) {
      consume(Integer.parseInt(args[1]), args.length > 2 ? args[2] : "ok", command.equals("read"));
      return;
    }
    Properties properties = new Properties();
    properties.put("bootstrap.servers", BROKER);
    properties.put("enable.idempotence", "true");
    properties.put("acks", "all");
    properties.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
    properties.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
    try (var producer = new KafkaProducer<String, String>(properties)) {
      if (command.equals("send")) {
        publish(producer, JSON.writeValueAsString(new Event(args[1], args[2], args[3], 1)));
      } else if (command.equals("order")) {
        long started = System.nanoTime();
        Event event = new Event(args[1], args[2], args[3], 1);
        try (var db = database()) {
          db.setAutoCommit(false);
          try (var order =
                  statement(
                      db,
                      "INSERT INTO orders VALUES (?,?) ON CONFLICT (order_id) DO UPDATE SET"
                          + " status=EXCLUDED.status",
                      event.orderId(),
                      event.status());
              var outbox =
                  statement(
                      db,
                      "INSERT INTO outbox(event_id,order_id,payload) VALUES (?,?,?)",
                      event.eventId(),
                      event.orderId(),
                      JSON.writeValueAsString(event))) {
            order.executeUpdate();
            outbox.executeUpdate();
            db.commit();
          } catch (Exception error) {
            db.rollback();
            throw error;
          }
        }
        System.out.println("saved " + event.eventId());
        trace("orders", event, "saved", started);
      } else if (command.equals("relay")) {
        // В учебном стенде работает один релей
        try (var db = database();
            var query =
                statement(
                    db,
                    "SELECT event_id,payload FROM outbox WHERE NOT published ORDER BY sequence");
            var rows = query.executeQuery()) {
          int count = 0;
          while (rows.next()) {
            publish(producer, rows.getString("payload"));
            if (args.length > 1 && args[1].equals("crash")) Runtime.getRuntime().halt(24);
            try (var update =
                statement(
                    db,
                    "UPDATE outbox SET published=true WHERE event_id=?",
                    rows.getString("event_id"))) {
              update.executeUpdate();
            }
            count++;
          }
          System.out.println("relayed " + count);
        }
      } else {
        throw new IllegalArgumentException("use send, read, consume, order or relay");
      }
    }
  }
}
