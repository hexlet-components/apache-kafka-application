import os
import sys
import time

from confluent_kafka import Consumer, Producer


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("use seed, ok, fail, before, after or unsafe")
    mode = sys.argv[1]
    topic = os.environ.get("KAFKA_TOPIC", "offsets-lab")
    broker = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    if mode == "seed":
        producer = Producer({"bootstrap.servers": broker})
        errors = []

        def delivered(error, message):
            if error is not None:
                errors.append(error)

        for value in (b"event-1", b"event-2"):
            producer.produce(topic, partition=0, value=value, on_delivery=delivered)
        if producer.flush(30) != 0 or errors:
            raise RuntimeError(f"delivery failed: {errors}")
        print("seeded 2")
        return
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": os.environ.get("KAFKA_GROUP", "offsets-reader"),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 6000,
            "heartbeat.interval.ms": 1000,
        }
    )
    try:
        consumer.subscribe([topic])
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            print(f"received {message.offset()} {message.value().decode()}", flush=True)
            if mode == "fail":
                raise RuntimeError("processing failed; stop without commit")
            if mode == "unsafe" and message.offset() == 0:
                print("processing failed; INCORRECTLY continuing", flush=True)
                continue
            print(f"processed {message.offset()}", flush=True)
            if mode == "before":
                os._exit(86)
            consumer.commit(message=message, asynchronous=False)
            print(f"committed {message.offset() + 1}", flush=True)
            if mode == "after":
                os._exit(86)
            return
        raise RuntimeError("no record within 45 seconds")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
