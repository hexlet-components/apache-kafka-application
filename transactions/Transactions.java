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

public class Transactions {
  static String env(String name, String fallback) {
    return System.getenv().getOrDefault(name, fallback);
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 1) throw new IllegalArgumentException("use seed, abort, commit or read");
    String mode = args[0];
    String input = env("TX_INPUT", "transaction-input");
    String output = env("TX_OUTPUT", "transaction-output");
    String group = env("KAFKA_GROUP", "transaction-reader");
    String broker = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
    var pc = new Properties();
    pc.put("bootstrap.servers", broker);
    pc.put("key.serializer", StringSerializer.class.getName());
    pc.put("value.serializer", StringSerializer.class.getName());
    if (mode.equals("seed")) {
      try (var producer = new KafkaProducer<String, String>(pc)) {
        producer.send(new ProducerRecord<>(input, 0, "order-201", "paid")).get();
      }
      System.out.println("seeded 1");
      return;
    }
    var cc = new Properties();
    cc.put("bootstrap.servers", broker);
    cc.put("group.id", group);
    cc.put("key.deserializer", StringDeserializer.class.getName());
    cc.put("value.deserializer", StringDeserializer.class.getName());
    cc.put("auto.offset.reset", "earliest");
    cc.put("enable.auto.commit", "false");
    cc.put("max.poll.records", "1");
    cc.put("isolation.level", "read_committed");
    try (var consumer = new KafkaConsumer<String, String>(cc)) {
      if (mode.equals("read")) {
        consumer.assign(List.of(new TopicPartition(output, 0)));
        consumer.seekToBeginning(List.of(new TopicPartition(output, 0)));
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        int count = 0;
        while (System.nanoTime() < deadline) {
          for (var record : consumer.poll(Duration.ofMillis(500))) {
            System.out.printf("visible %s %s%n", record.key(), record.value());
            count++;
          }
        }
        System.out.printf("visible_count %d%n", count);
        return;
      }
      if (!mode.equals("commit") && !mode.equals("abort"))
        throw new IllegalArgumentException("unknown transaction mode");
      pc.put("transactional.id", env("TRANSACTIONAL_ID", "transform-" + group));
      try (var producer = new KafkaProducer<String, String>(pc)) {
        producer.initTransactions();
        consumer.subscribe(List.of(input));
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (System.nanoTime() < deadline) {
          for (var record : consumer.poll(Duration.ofSeconds(1))) {
            System.out.printf("input_offset %d%n", record.offset());
            producer.beginTransaction();
            try {
              producer.send(new ProducerRecord<>(output, 0, record.key(), "ready")).get();
              var partition = new TopicPartition(record.topic(), record.partition());
              producer.sendOffsetsToTransaction(
                  Map.of(partition, new OffsetAndMetadata(record.offset() + 1)),
                  consumer.groupMetadata());
              if (mode.equals("abort")) {
                producer.abortTransaction();
                System.out.println("aborted; input position unchanged");
              } else {
                producer.commitTransaction();
                System.out.printf("committed next_offset %d%n", record.offset() + 1);
              }
            } catch (Exception error) {
              producer.abortTransaction();
              throw error;
            }
            return;
          }
        }
        throw new IllegalStateException("no input within 45 seconds");
      }
    }
  }
}
