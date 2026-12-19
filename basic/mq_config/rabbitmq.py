import os

import aio_pika
from aio_pika.abc import AbstractConnection

SIMPLE_QUEUE = "simple.queue"


async def connect_rabbitmq() -> AbstractConnection:
    url = os.getenv("RABBITMQ_URL", "amqp://hmall:123@127.0.0.1:25672/%2Fhmall")
    return await aio_pika.connect(url, timeout=5)
