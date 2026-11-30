import json
import os
import sys
import time
import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition, OFFSET_BEGINNING

topic = os.environ.get("KAFKA_TOPIC", "errors-orders")
broker = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
group = os.environ.get("KAFKA_GROUP", "errors-reader")
producer = Producer(
    {
        "bootstrap.servers": broker,
        "broker.address.family": "v4",
        "enable.idempotence": True,
    }
)


def publish(target, key, payload):
    errors = []
    producer.produce(
        target,
        key=key,
        value=payload,
        partition=0,
        on_delivery=lambda error, record: errors.append(error) if error else None,
    )
    if producer.flush(15) or errors:
        raise RuntimeError(f"publication failed: {errors}")


command, count = sys.argv[1], int(sys.argv[2])
if command == "seed":
    for event_id, status in (
        ("temporary-1", "created"),
        ("bad-1", "unknown"),
        ("paid-1", "paid"),
    ):
        publish(
            topic,
            "order-101",
            json.dumps(
                {
                    "event_id": event_id,
                    "order_id": "order-101",
                    "status": status,
                    "schema_version": 1,
                }
            ),
        )
    print("seeded 3")
    raise SystemExit(0)
consumer = Consumer(
    {
        "bootstrap.servers": broker,
        "broker.address.family": "v4",
        "group.id": group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    }
)
if command == "dlt":
    consumer.assign([TopicPartition(topic + "-dlt", 0, OFFSET_BEGINNING)])
else:
    consumer.subscribe([topic])
try:
    with psycopg.connect(
        os.environ.get(
            "DATABASE_URL", "postgresql://lesson:lesson@localhost:25432/orders"
        ),
        autocommit=True,
    ) as db:
        received = 0
        deadline = time.monotonic() + 60
        while received < count and time.monotonic() < deadline:
            record = consumer.poll(1)
            if record is None:
                continue
            if record.error():
                raise RuntimeError(record.error())
            if command == "dlt":
                print(record.value().decode())
                received += 1
                continue
            message = {}
            problem = None
            try:
                message = json.loads(record.value())
                if not isinstance(message, dict):
                    message = {}
                    raise ValueError("invalid event")
                if (
                    message.get("schema_version") != 1
                    or message.get("status") not in ("created", "paid")
                    or not message.get("event_id")
                    or not message.get("order_id")
                ):
                    raise ValueError("invalid event")
            except (ValueError, TypeError) as error:
                problem = error
            if problem is None:
                for attempt in range(1, 4):
                    try:
                        print(f"attempt {message['event_id']} {attempt}", flush=True)
                        if message["event_id"] == "temporary-1" and attempt < 3:
                            raise psycopg.OperationalError("temporary database failure")
                        with db.transaction():
                            inserted = db.execute(
                                "INSERT INTO processed_events VALUES (%s) ON CONFLICT DO NOTHING RETURNING event_id",
                                (message["event_id"],),
                            ).fetchone()
                            if inserted:
                                db.execute(
                                    "INSERT INTO order_results VALUES (%s,%s,1) ON CONFLICT(order_id) DO UPDATE SET status=EXCLUDED.status,applied_count=order_results.applied_count+1",
                                    (message["order_id"], message["status"]),
                                )
                        problem = None
                        break
                    except psycopg.Error as error:
                        problem = error
                        if attempt < 3:
                            time.sleep(attempt * 0.1)
            event_id = message.get("event_id", "")
            if problem is not None:
                envelope = {
                    "event_id": event_id,
                    "source_topic": record.topic(),
                    "source_partition": record.partition(),
                    "source_offset": record.offset(),
                    "reason": str(problem),
                    "payload": record.value().decode(),
                }
                publish(topic + "-dlt", record.key(), json.dumps(envelope))
                print(f"dead-letter {event_id} offset={record.offset()}", flush=True)
            else:
                print(f"processed {event_id} offset={record.offset()}", flush=True)
            consumer.commit(message=record, asynchronous=False)
            received += 1
        if received != count:
            raise TimeoutError("read deadline exceeded")
finally:
    consumer.close()
