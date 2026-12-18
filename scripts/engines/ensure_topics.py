#!/usr/bin/env python3
"""Create the two pipeline topics if they are missing (idempotent)."""
import sys

from confluent_kafka.admin import AdminClient, NewTopic

bootstrap, *topics = sys.argv[1:]
admin = AdminClient({"bootstrap.servers": bootstrap})
existing = set(admin.list_topics(timeout=10).topics)
missing = [t for t in topics if t not in existing]
if not missing:
    print("topics present:", " ".join(topics))
    sys.exit(0)
for t, fut in admin.create_topics([NewTopic(topic, 1, 1) for topic in missing]).items():
    try:
        fut.result(10)
        print("created", t)
    except Exception as exc:
        print("create failed", t, exc)
