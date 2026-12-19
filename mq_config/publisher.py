from aio_pika import Message

from .rabbitmq import SIMPLE_QUEUE, connect_rabbitmq


async def publish_message(text: str) -> None:
    connection = await connect_rabbitmq()
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        # 默认交换机根据 routing_key 把消息路由到同名队列。
        await channel.default_exchange.publish(
            Message(
                text.encode("utf-8"),
                content_type="text/plain",
                content_encoding="utf-8",
            ),
            routing_key=SIMPLE_QUEUE,
            timeout=5,
        )
