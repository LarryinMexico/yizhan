from aiokafka import AIOKafkaProducer


def create_producer(bootstrap_servers: str) -> AIOKafkaProducer:
    """acks="all" waits for the broker to persist each record; idempotence prevents
    duplicates caused by the producer's own retries."""
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
    )
