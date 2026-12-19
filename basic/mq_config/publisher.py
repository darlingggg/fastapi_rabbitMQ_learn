from aio_pika import Message
import json
from .rabbitmq import SIMPLE_QUEUE, connect_rabbitmq


async def publish_message(text: str) -> None:
    connection = await connect_rabbitmq()
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        # 默认交换机根据 routing_key 把消息路由到同名队列。 默认交换机是自动绑定的，会将队列名称作为绑定key
        await channel.default_exchange.publish(
            Message(text.encode("utf-8")),
            routing_key=SIMPLE_QUEUE,
            timeout=5,
        )

async def publish_json(message) -> None:
    connection = await connect_rabbitmq()
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        await channel.default_exchange.publish(
            Message(
                body=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                content_type="application/json",
                content_encoding="utf-8",
            ),
            routing_key="object.queue",
        )
