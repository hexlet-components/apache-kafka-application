import os
import sys
import time
from confluent_kafka import Consumer, Producer

mode = sys.argv[1]
role = os.environ.get("KAFKA_USER", "publisher" if mode == "send" else "reader")
config = {
    "bootstrap.servers": "localhost:19094",
    "broker.address.family": "v4",
    "security.protocol": "SASL_SSL",
    "ssl.ca.location": "secrets/ca.pem",
    "sasl.mechanism": "PLAIN",
    "sasl.username": role,
    "sasl.password": os.environ.get("KAFKA_PASSWORD", f"{role}-lab"),
}
if mode == "send":
    producer = Producer(
        {**config, "enable.idempotence": False, "delivery.timeout.ms": 10000}
    )
    errors = []

    def delivered(error, message):
        if error is not None:
            errors.append(error)

    producer.produce(
        "secure-orders",
        key="order-101",
        value='{"event_id":"secure-1","order_id":"order-101","status":"paid"}',
        on_delivery=delivered,
    )
    if producer.flush(15) or errors:
        raise RuntimeError(f"delivery failed: {errors}")
    print("sent secure-1")
elif mode == "read":
    consumer = Consumer(
        {
            **config,
            "group.id": "secure-reader",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    try:
        consumer.subscribe(["secure-orders"])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            print(message.value().decode())
            break
        else:
            raise RuntimeError("expected a record")
    finally:
        consumer.close()
else:
    raise SystemExit("use send or read")
