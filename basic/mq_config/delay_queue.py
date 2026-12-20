from time import time_ns

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractQueue


DELAY_QUEUE = "demo.native.delay.queue"


async def declare_delay_queue(
    channel: AbstractChannel, queue_name: str = DELAY_QUEUE
) -> AbstractQueue:
    # RabbitMQ 4.4 的原生延迟投递由仲裁队列处理。
    return await channel.declare_queue(
        queue_name, durable=True, arguments={"x-queue-type": "quorum"}
    )


async def publish_delayed_message(
    channel: AbstractChannel, text: str, delay_ms: int, *, queue_name: str = DELAY_QUEUE
) -> int:
    if delay_ms < 0:
        raise ValueError("delay_ms 不能为负数")

    # 消息头使用 Unix 时间戳（毫秒），发送时把相对延迟换算为投递时间。
    delivery_time_ms = time_ns() // 1_000_000 + delay_ms
    await channel.default_exchange.publish(
        Message(
            text.encode("utf-8"),
            delivery_mode=DeliveryMode.PERSISTENT,
            headers={"x-opt-delivery-time": delivery_time_ms},
        ),
        routing_key=queue_name,
        timeout=5,
    )
    return delivery_time_ms
