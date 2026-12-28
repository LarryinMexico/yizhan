import uuid

from aiokafka import AIOKafkaProducer

from yizhan.queue.records import DeliveryRecord, DlqRecord
from yizhan.queue.topics import DELIVERIES_TOPIC, DLQ_TOPIC


def create_producer(bootstrap_servers: str) -> AIOKafkaProducer:
    """acks="all" waits for the broker to persist each record; idempotence prevents
    duplicates caused by the producer's own retries."""
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
    )


async def publish_delivery(
    producer: AIOKafkaProducer, *, endpoint_id: uuid.UUID, record: DeliveryRecord
) -> None:
    """Returns once the broker has acknowledged the record. Keyed by endpoint, so one
    endpoint's deliveries share a partition."""
    await producer.send_and_wait(
        DELIVERIES_TOPIC, value=record.encode(), key=str(endpoint_id).encode()
    )


async def publish_dlq(producer: AIOKafkaProducer, record: DlqRecord) -> None:
    key = str(record.delivery_id).encode() if record.delivery_id else None
    await producer.send_and_wait(DLQ_TOPIC, value=record.encode(), key=key)
