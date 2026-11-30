import os
import sys
import time

from confluent_kafka import Consumer, OFFSET_BEGINNING, Producer, TopicPartition


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("use seed, abort, commit or read")
    mode = sys.argv[1]
    input_topic = os.environ.get("TX_INPUT", "transaction-input")
    output_topic = os.environ.get("TX_OUTPUT", "transaction-output")
    group = os.environ.get("KAFKA_GROUP", "transaction-reader")
    broker = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    if mode == "seed":
        producer = Producer({"bootstrap.servers": broker})
        errors = []

        def delivered(error, message):
            if error is not None:
                errors.append(error)

        producer.produce(
            input_topic,
            partition=0,
            key=b"order-201",
            value=b"paid",
            on_delivery=delivered,
        )
        if producer.flush(30) != 0 or errors:
            raise RuntimeError(f"delivery failed: {errors}")
        print("seeded 1")
        return
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": group,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        }
    )
    try:
        if mode == "read":
            consumer.assign([TopicPartition(output_topic, 0, OFFSET_BEGINNING)])
            deadline = time.monotonic() + 5
            count = 0
            while time.monotonic() < deadline:
                message = consumer.poll(0.5)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error())
                print(f"visible {message.key().decode()} {message.value().decode()}")
                count += 1
            print(f"visible_count {count}")
            return
        if mode not in ("commit", "abort"):
            raise ValueError("unknown transaction mode")
        producer = Producer(
            {
                "bootstrap.servers": broker,
                "transactional.id": os.environ.get(
                    "TRANSACTIONAL_ID", "transform-" + group
                ),
            }
        )
        producer.init_transactions(30)
        consumer.subscribe([input_topic])
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            print(f"input_offset {message.offset()}")
            producer.begin_transaction()
            try:
                errors = []

                def delivered(error, result):
                    if error is not None:
                        errors.append(error)

                producer.produce(
                    output_topic,
                    partition=0,
                    key=message.key(),
                    value=b"ready",
                    on_delivery=delivered,
                )
                if producer.flush(30) != 0 or errors:
                    raise RuntimeError(f"delivery failed: {errors}")
                producer.send_offsets_to_transaction(
                    [
                        TopicPartition(
                            message.topic(), message.partition(), message.offset() + 1
                        )
                    ],
                    consumer.consumer_group_metadata(),
                    30,
                )
                if mode == "abort":
                    producer.abort_transaction(30)
                    print("aborted; input position unchanged")
                else:
                    producer.commit_transaction(30)
                    print(f"committed next_offset {message.offset() + 1}")
            except BaseException:
                producer.abort_transaction(30)
                raise
            return
        raise RuntimeError("no input within 45 seconds")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
