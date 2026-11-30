import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

public class Secure {
  public static void main(String[] args) throws Exception {
    if (args.length != 1 || (!args[0].equals("send") && !args[0].equals("read"))) {
      throw new IllegalArgumentException("use send or read");
    }
    boolean sending = args[0].equals("send");
    String role = System.getenv().getOrDefault("KAFKA_USER", sending ? "publisher" : "reader");
    String password = System.getenv().getOrDefault("KAFKA_PASSWORD", role + "-lab");
    var config = new Properties();
    config.put("bootstrap.servers", "localhost:19094");
    config.put("security.protocol", "SASL_SSL");
    config.put("sasl.mechanism", "PLAIN");
    config.put(
        "sasl.jaas.config",
        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\""
            + role
            + "\" password=\""
            + password
            + "\";");
    config.put("ssl.truststore.type", "PEM");
    config.put("ssl.truststore.certificates", Files.readString(Path.of("secrets/ca.pem")));
    config.put("enable.idempotence", "false");
    config.put("delivery.timeout.ms", "10000");
    config.put("request.timeout.ms", "5000");
    config.put("max.block.ms", "30000");
    if (sending) {
      config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
      config.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
      try (var producer = new KafkaProducer<String, String>(config)) {
        producer
            .send(
                new ProducerRecord<>(
                    "secure-orders",
                    "order-101",
                    "{\"event_id\":\"secure-1\",\"order_id\":\"order-101\",\"status\":\"paid\"}"))
            .get();
      }
      System.out.println("sent secure-1");
    } else {
      config.put("group.id", "secure-reader");
      config.put("auto.offset.reset", "earliest");
      config.put("enable.auto.commit", "false");
      config.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
      config.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
      try (var consumer = new KafkaConsumer<String, String>(config)) {
        consumer.subscribe(List.of("secure-orders"));
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
          for (var record : consumer.poll(Duration.ofSeconds(1))) {
            System.out.println(record.value());
            return;
          }
        }
        throw new IllegalStateException("expected a record");
      }
    }
  }
}
