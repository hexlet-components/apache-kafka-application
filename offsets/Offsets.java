import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class Offsets {
  static String env(String name, String fallback) {
    return System.getenv().getOrDefault(name, fallback);
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 1)
      throw new IllegalArgumentException("use seed, ok, fail, before, after or unsafe");
    String mode = args[0];
    String topic = env("KAFKA_TOPIC", "offsets-lab");
    var config = new Properties();
    config.put("bootstrap.servers", env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"));
    if (mode.equals("seed")) {
      config.put("key.serializer", StringSerializer.class.getName());
      config.put("value.serializer", StringSerializer.class.getName());
      try (var producer = new KafkaProducer<String, String>(config)) {
        for (String value : List.of("event-1", "event-2")) {
          producer.send(new ProducerRecord<>(topic, 0, null, value)).get();
        }
      }
      System.out.println("seeded 2");
      return;
    }
    config.put("group.id", env("KAFKA_GROUP", "offsets-reader"));
    config.put("auto.offset.reset", "earliest");
    config.put("enable.auto.commit", "false");
    config.put("max.poll.records", "1");
    config.put("session.timeout.ms", "6000");
    config.put("heartbeat.interval.ms", "1000");
    config.put("key.deserializer", StringDeserializer.class.getName());
    config.put("value.deserializer", StringDeserializer.class.getName());
    try (var consumer = new KafkaConsumer<String, String>(config)) {
      consumer.subscribe(List.of(topic));
      long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
      while (System.nanoTime() < deadline) {
        for (var record : consumer.poll(Duration.ofSeconds(1))) {
          System.out.printf("received %d %s%n", record.offset(), record.value());
          if (mode.equals("fail"))
            throw new IllegalStateException("processing failed; stop without commit");
          if (mode.equals("unsafe") && record.offset() == 0) {
            System.out.println("processing failed; INCORRECTLY continuing");
            continue;
          }
          System.out.printf("processed %d%n", record.offset());
          if (mode.equals("before")) Runtime.getRuntime().halt(86);
          var partition = new TopicPartition(record.topic(), record.partition());
          consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
          System.out.printf("committed %d%n", record.offset() + 1);
          if (mode.equals("after")) Runtime.getRuntime().halt(86);
          return;
        }
      }
      throw new IllegalStateException("no record within 45 seconds");
    }
  }
}
