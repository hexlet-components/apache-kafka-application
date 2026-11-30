import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

public class Errors {
  static final ObjectMapper JSON = new ObjectMapper();
  static final String TOPIC = App.env("KAFKA_TOPIC", "errors-orders");

  static void publish(
      KafkaProducer<String, String> producer, String target, String key, String value)
      throws Exception {
    producer.send(new ProducerRecord<>(target, 0, key, value)).get();
  }

  public static void main(String[] args) throws Exception {
    String command = args[0];
    int count = Integer.parseInt(args[1]);
    var config = new Properties();
    config.put("bootstrap.servers", App.env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"));
    config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
    config.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
    config.put("enable.idempotence", "true");
    try (var producer = new KafkaProducer<String, String>(config)) {
      if (command.equals("seed")) {
        for (var pair :
            List.of(
                List.of("temporary-1", "created"),
                List.of("bad-1", "unknown"),
                List.of("paid-1", "paid"))) {
          publish(
              producer,
              TOPIC,
              "order-101",
              JSON.writeValueAsString(new App.Event(pair.get(0), "order-101", pair.get(1), 1)));
        }
        System.out.println("seeded 3");
        return;
      }
      config.put("group.id", App.env("KAFKA_GROUP", "errors-reader"));
      config.put("enable.auto.commit", "false");
      config.put("auto.offset.reset", "earliest");
      config.put("max.poll.records", "1");
      config.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
      config.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
      try (var consumer = new KafkaConsumer<String, String>(config);
          var db = App.database()) {
        if (command.equals("dlt")) {
          var partition = new TopicPartition(TOPIC + "-dlt", 0);
          consumer.assign(List.of(partition));
          consumer.seekToBeginning(List.of(partition));
        } else consumer.subscribe(List.of(TOPIC));
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        int received = 0;
        while (received < count && System.nanoTime() < deadline) {
          for (var record : consumer.poll(Duration.ofSeconds(1))) {
            if (command.equals("dlt")) {
              System.out.println(record.value());
              received++;
              continue;
            }
            App.Event event = null;
            Exception problem = null;
            try {
              event = JSON.readValue(record.value(), App.Event.class);
              if (event.schemaVersion() != 1
                  || event.eventId() == null
                  || event.orderId() == null
                  || (!"created".equals(event.status()) && !"paid".equals(event.status())))
                throw new IllegalArgumentException("invalid event");
            } catch (Exception error) {
              problem = error;
            }
            if (problem == null) {
              for (int attempt = 1; attempt <= 3; attempt++) {
                try {
                  System.out.printf("attempt %s %d%n", event.eventId(), attempt);
                  if (event.eventId().equals("temporary-1") && attempt < 3)
                    throw new java.sql.SQLException("temporary database failure");
                  App.apply(db, event, "ok");
                  problem = null;
                  break;
                } catch (java.sql.SQLException error) {
                  problem = error;
                  if (attempt < 3) Thread.sleep(attempt * 100L);
                }
              }
            }
            String id = event == null || event.eventId() == null ? "" : event.eventId();
            if (problem != null) {
              String envelope =
                  JSON.writeValueAsString(
                      Map.of(
                          "event_id",
                          id,
                          "source_topic",
                          record.topic(),
                          "source_partition",
                          record.partition(),
                          "source_offset",
                          record.offset(),
                          "reason",
                          problem.getMessage(),
                          "payload",
                          record.value()));
              publish(producer, TOPIC + "-dlt", record.key(), envelope);
              System.out.printf("dead-letter %s offset=%d%n", id, record.offset());
            } else System.out.printf("processed %s offset=%d%n", id, record.offset());
            consumer.commitSync(
                Map.of(
                    new TopicPartition(record.topic(), record.partition()),
                    new OffsetAndMetadata(record.offset() + 1)));
            received++;
          }
        }
        if (received != count) throw new IllegalStateException("read deadline exceeded");
      }
    }
  }
}
