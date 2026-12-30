"""Check only records appended after the per-partition Kafka snapshot."""

import json
import sys


def end_offsets(topic, snapshot):
    offsets = {}
    for line in snapshot.splitlines():
        name, partition, offset = line.split(":")
        if name != topic or not offset.isdecimal():
            raise ValueError(f"Unexpected offset: {line}")
        offsets[int(partition)] = int(offset)
    if offsets.keys() != set(range(1 if topic == "recommendations" else 3)):
        raise ValueError(f"Incomplete offsets for {topic}")
    return offsets


def check(topic, offsets, lines, batch_id):
    products = set()
    published = False
    for line in lines:
        if not line.endswith("\n"):  # The observer can still be writing this record.
            continue
        partition, offset, key, *values = line.rstrip("\r\n").split("\t", 3)
        start = offsets[int(partition.removeprefix("Partition:"))]
        if int(offset.removeprefix("Offset:")) < start:
            continue
        if topic == "primary.products.filtered":
            products.add(key)
            continue
        data = json.loads(values[0])
        elena = key == "Елена" and data.get("client_id") == key
        if topic == "primary.client.events":
            if (elena and data.get("event_type") == "product_search" and data.get("query") == "Shulz Boys"
                    and data.get("occurred_at") and data.get("event_id")
                    and data.get("matched_product_ids") == ["product-001"]):
                return data["event_id"]
        elif data.get("batch_id") == batch_id:
            if not elena or not data.get("generated_at") or data.get("product_ids") != ["product-005", "product-002"]:
                return False
            published = True
    if topic == "primary.products.filtered":
        return products == {f"product-{i:03}" for i in range(1, 7)}
    return published


if __name__ == "__main__":
    topic, snapshot, batch_id = sys.argv[1:]
    result = check(topic, end_offsets(topic, snapshot), sys.stdin, batch_id)
    if not result:
        sys.exit(1)
    if topic == "primary.client.events":
        print(result)
