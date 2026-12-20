"""Dump a Kafka-API topic back into batch files, so the queue run can be checked
by the same independent tools as a folder run (profile_feed.py, reconcile.py).

Stretch (decisions/STRETCH-folder-to-queue.md). This is a second, independent reader of the topic: plain
kafka-python, no Spark, no consumer group (it never commits offsets, so it
cannot disturb the streaming job). Every message carries a batch_file header;
messages are grouped by it and written as headerless CSV files, one per batch,
in offset order within each partition.

    python3 tools/topic_to_files.py --bootstrap localhost:19092 \
        --topic shopper-events --out /tmp/topic_dump

A replay re-publishes batches under their original names, so a dump taken after
a replay would merge the copies into one file. Dump the run before any replay.
Row order inside a file is by partition, then offset: the topic does not keep
the original order across partitions.
"""
import argparse
import collections
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:19092")
    ap.add_argument("--topic", default="shopper-events")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()

    c = KafkaConsumer(bootstrap_servers=a.bootstrap.split(","), group_id=None,
                      enable_auto_commit=False, consumer_timeout_ms=5000)
    parts = [TopicPartition(a.topic, p) for p in sorted(c.partitions_for_topic(a.topic))]
    c.assign(parts)
    c.seek_to_beginning(*parts)
    end = c.end_offsets(parts)

    files = collections.defaultdict(list)   # batch_file -> [(partition, offset, line)]
    n = 0
    for m in c:
        name = dict(m.headers).get("batch_file", b"").decode() or f"kafka_p{m.partition}_o{m.offset}"
        files[name].append((m.partition, m.offset, m.value.decode("utf-8")))
        n += 1
        if all(c.position(tp) >= end[tp] for tp in parts):
            break
    c.close()

    a.out.mkdir(parents=True, exist_ok=True)
    for name, rows in files.items():
        rows.sort()
        (a.out / name).write_text("".join(r[2] + "\n" for r in rows), encoding="utf-8")
    print(f"{n} messages from {len(parts)} partitions -> {len(files)} files in {a.out}")
    print("end offsets: " + ", ".join(f"p{tp.partition}={end[tp]}" for tp in parts))


if __name__ == "__main__":
    main()
