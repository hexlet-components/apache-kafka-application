import json
import os
import sys
import time
import uuid
from typing import Any

import psycopg
from confluent_kafka import Consumer, OFFSET_BEGINNING, Producer, TopicPartition

BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.environ.get("KAFKA_TOPIC", "application-orders")
GROUP = os.environ.get("KAFKA_GROUP", "application-reader")
DATABASE = os.environ.get(
    "DATABASE_URL", "postgresql://lesson:lesson@localhost:25432/orders"
)


def event(args: list[str]) -> dict[str, Any]:
    event_id, order_id, status = args
    message = {
        "event_id": event_id,
        "order_id": order_id,
        "status": status,
        "schema_version": 1,
    }
    if os.environ.get("KAFKA_TRACE") == "1":
        message["correlation_id"] = os.environ.get(
            "CORRELATION_ID", f"operation-{order_id}"
        )
        message["causation_id"] = os.environ.get("CAUSATION_ID", f"command-{event_id}")
    return message


def trace(role: str, message: dict[str, Any], outcome: str, started: float) -> None:
    if os.environ.get("KAFKA_TRACE") != "1":
        return
    entry = {
        "role": role,
        "event_id": message["event_id"],
        "correlation_id": message.get("correlation_id"),
        "causation_id": message.get("causation_id"),
        "attempt_id": str(uuid.uuid4()),
        "outcome": outcome,
        "duration_ms": round((time.monotonic() - started) * 1000),
    }
    print(json.dumps(entry), file=sys.stderr, flush=True)


def publish(producer: Producer, payload: str) -> None:
    started = time.monotonic()
    message = json.loads(payload)
    errors: list[str] = []

    def delivered(error: Any, record: Any) -> None:
        if error is not None:
            errors.append(str(error))

    producer.produce(
        TOPIC,
        key=message["order_id"].encode(),
        value=payload.encode(),
        partition=0,
        on_delivery=delivered,
    )
    if producer.flush(15) != 0 or errors:
        raise RuntimeError(f"publication failed: {errors}")
    print(f"published {message['event_id']}", flush=True)
    trace(
        "relay" if sys.argv[1] == "relay" else "producer", message, "published", started
    )


def apply(connection: Any, message: dict[str, Any], mode: str) -> Any:
    # Уникальный ID и прикладной результат меняются в одной транзакции
    with connection.transaction():
        inserted = connection.execute(
            "INSERT INTO processed_events(event_id) VALUES (%s) "
            "ON CONFLICT DO NOTHING RETURNING event_id",
            (message["event_id"],),
        ).fetchone()
        if mode == "fail":
            raise RuntimeError("processing failed; transaction rolled back")
        if inserted is not None:
            connection.execute(
                "INSERT INTO order_results VALUES (%s, %s, 1) "
                "ON CONFLICT (order_id) DO UPDATE "
                "SET status = EXCLUDED.status, "
                "applied_count = order_results.applied_count + 1",
                (message["order_id"], message["status"]),
            )
    return inserted


def decode_event(payload: bytes) -> dict[str, Any]:
    message = json.loads(payload)
    if message.get("schema_version") != 1:
        raise ValueError("unsupported schema_version")
    return message


def consume(count: int, mode: str) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": BROKER,
            "broker.address.family": "v4",
            "group.id": GROUP,
            "session.timeout.ms": 6000,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([TOPIC])
    try:
        with psycopg.connect(DATABASE, autocommit=True) as connection:
            deadline = time.monotonic() + 45
            processed = 0
            while processed < count and time.monotonic() < deadline:
                record = consumer.poll(1)
                if record is None:
                    continue
                if record.error():
                    raise RuntimeError(record.error())
                message = decode_event(record.value())
                started = time.monotonic()
                try:
                    inserted = apply(connection, message, mode)
                except Exception:
                    trace("consumer", message, "failed", started)
                    raise
                result = "applied" if inserted is not None else "duplicate"
                trace("consumer", message, result, started)
                print(
                    f"{result} {message['event_id']} offset={record.offset()}",
                    flush=True,
                )
                if mode == "crash":
                    # Аварийный выход пропускает close и commit Kafka
                    os._exit(23)
                # commit(message=...) сохраняет offset записи + 1
                consumer.commit(message=record, asynchronous=False)
                processed += 1
            if processed != count:
                raise TimeoutError(f"expected {count}, received {processed}")
    finally:
        # Штатный выход с отключённым автокоммитом не фиксирует ошибочную запись
        consumer.close()


def read(count: int) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": BROKER,
            "broker.address.family": "v4",
            "group.id": GROUP,
            "enable.auto.commit": False,
        }
    )
    try:
        consumer.assign([TopicPartition(TOPIC, 0, OFFSET_BEGINNING)])
        deadline = time.monotonic() + 45
        received = 0
        while received < count and time.monotonic() < deadline:
            record = consumer.poll(1)
            if record is None:
                continue
            if record.error():
                raise RuntimeError(record.error())
            print(record.value().decode())
            received += 1
        if received != count:
            raise TimeoutError("read deadline exceeded")
    finally:
        consumer.close()


def save_order(message: dict[str, Any]) -> None:
    started = time.monotonic()
    with psycopg.connect(DATABASE) as connection:
        connection.execute(
            "INSERT INTO orders VALUES (%s, %s) ON CONFLICT (order_id) "
            "DO UPDATE SET status = EXCLUDED.status",
            (message["order_id"], message["status"]),
        )
        connection.execute(
            "INSERT INTO outbox(event_id, order_id, payload) VALUES (%s, %s, %s)",
            (
                message["event_id"],
                message["order_id"],
                json.dumps(message, separators=(",", ":")),
            ),
        )
    print(f"saved {message['event_id']}", flush=True)
    trace("orders", message, "saved", started)


def relay(producer: Producer, mode: str) -> None:
    # В учебном стенде работает один релей
    with psycopg.connect(DATABASE) as connection:
        rows = connection.execute(
            "SELECT event_id, payload FROM outbox WHERE NOT published ORDER BY sequence"
        ).fetchall()
        for event_id, payload in rows:
            publish(producer, payload)
            if mode == "crash":
                os._exit(24)
            connection.execute(
                "UPDATE outbox SET published = true WHERE event_id = %s", (event_id,)
            )
    print(f"relayed {len(rows)}", flush=True)


def main() -> None:
    command, *args = sys.argv[1:]
    mode = args[1] if len(args) > 1 else "ok"
    if command == "read":
        read(int(args[0]))
    elif command == "consume":
        consume(int(args[0]), mode)
    elif command == "order":
        save_order(event(args))
    else:
        producer = Producer(
            {
                "bootstrap.servers": BROKER,
                "broker.address.family": "v4",
                "enable.idempotence": True,
                "acks": "all",
            }
        )
        if command == "send":
            publish(producer, json.dumps(event(args), separators=(",", ":")))
        elif command == "relay":
            relay(producer, args[0] if args else "ok")
        else:
            raise ValueError("use send, read, consume, order or relay")


if __name__ == "__main__":
    main()
