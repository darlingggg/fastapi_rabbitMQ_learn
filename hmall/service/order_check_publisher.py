import json
from time import time_ns

from aio_pika import DeliveryMode, Message

from ..config.rabbitmq import ORDER_CHECK_QUEUE, connect_rabbitmq, declare_order_check_queue


async def publish_order_check(
    order_id: int, delay_ms: int, *, queue_name: str = ORDER_CHECK_QUEUE
) -> int:
    if delay_ms < 0:
        raise ValueError("delay_ms 不能为负数")

    connection = await connect_rabbitmq()
    async with connection, connection.channel(on_return_raises=True) as channel:
        queue = await declare_order_check_queue(channel, queue_name)
        # 消息直接路由到订单检查队列，队列根据绝对时间戳延迟投递。
        delivery_time_ms = time_ns() // 1_000_000 + delay_ms
        await channel.default_exchange.publish(
            Message(
                json.dumps(order_id).encode("utf-8"),
                content_type="application/json",
                delivery_mode=DeliveryMode.PERSISTENT,
                headers={"x-opt-delivery-time": delivery_time_ms},
            ),
            routing_key=queue.name,
            timeout=5,
        )
        return delivery_time_ms
