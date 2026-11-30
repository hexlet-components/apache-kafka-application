import json
import sys
from pathlib import Path

if len(sys.argv) != 3 or sys.argv[1] not in ("old", "new"):
    raise SystemExit("old|new file.json")
mode, filename = sys.argv[1:]
message = json.loads(Path(filename).read_text())
# Лишние ключи допустимы, нужные поля проверяются явно
for field in ("event_id", "order_id", "status"):
    if not isinstance(message.get(field), str) or not message[field]:
        raise ValueError("required field missing")
if type(message.get("schema_version")) is not int or message["schema_version"] not in (
    1,
    2,
):
    raise ValueError("unsupported schema_version")
if message["status"] not in ("created", "paid"):
    raise ValueError("unknown status")
if mode == "new":
    if "source" in message and not isinstance(message["source"], str):
        raise ValueError("source must be a string")
    source = message.get("source") or "unknown"
    print(f"accepted {message['event_id']} {message['status']} source={source}")
else:
    print(f"accepted {message['event_id']} {message['status']}")
