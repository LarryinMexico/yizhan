"""Read what was published after a given moment."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition

from yizhan.queue.topics import TOPICS


class Tail:
    def __init__(self, consumer: AIOKafkaConsumer) -> None:
        self._consumer = consumer

    async def read(self, expected: int, *, within: float = 10) -> list[ConsumerRecord]:
        """Wait for `expected` records, then check briefly that no more arrive."""
        records: list[ConsumerRecord] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + within
        while len(records) < expected and loop.time() < deadline:
            for batch in (await self._consumer.getmany(timeout_ms=200)).values():
                records.extend(batch)
        for batch in (await self._consumer.getmany(timeout_ms=500)).values():
            records.extend(batch)
        return records


@asynccontextmanager
async def tail(bootstrap: str, topic: str) -> AsyncIterator[Tail]:
    """Start reading at the current end of the topic, so earlier tests do not show up."""
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        partitions = [TopicPartition(topic, p) for p in range(dict(TOPICS)[topic])]
        consumer.assign(partitions)
        await consumer.seek_to_end(*partitions)
        for partition in partitions:
            await consumer.position(partition)  # make the seek take effect now
        yield Tail(consumer)
    finally:
        await consumer.stop()
