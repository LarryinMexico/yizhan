from aiokafka.admin import AIOKafkaAdminClient, NewTopic

DELIVERIES_TOPIC = "deliveries"
DLQ_TOPIC = "deliveries.dlq"

# (name, partitions). Matches the topics created by kafka-init in compose.yaml.
TOPICS: tuple[tuple[str, int], ...] = ((DELIVERIES_TOPIC, 6), (DLQ_TOPIC, 1))


async def ensure_topics(bootstrap_servers: str) -> None:
    """Create any missing topics. Safe to call repeatedly."""
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        missing = [
            NewTopic(name=name, num_partitions=partitions, replication_factor=1)
            for name, partitions in TOPICS
            if name not in existing
        ]
        if missing:
            await admin.create_topics(missing)
    finally:
        await admin.close()
