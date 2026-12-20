import json
from time import time_ns

from aio_pika import DeliveryMode, Message

from ..config.rabbitmq import ORDER_CHECK_QUEUE, connect_rabbitmq, declare_order_check_topology

ORDER_CHECK_DELAYS_MS = (10_000, 15_000, 30_000)
ORDER_TIMEOUT_MS = sum(ORDER_CHECK_DELAYS_MS)
DEADLINE_HEADER = "x-order-check-deadline"
STEP_HEADER = "x-order-check-step"


async def publish_order_check(
    order_id: int,
    delay_ms: int,
    *,
    queue_name: str = ORDER_CHECK_QUEUE,
    deadline_ms: int | None = None,
    step: int = 0,
) -> int:
    if delay_ms < 0:
        raise ValueError("delay_ms 不能为负数")

    connection = await connect_rabbitmq()
    async with connection, connection.channel(on_return_raises=True) as channel:
        exchange, _, routing_key = await declare_order_check_topology(channel, queue_name)
        now_ms = time_ns() // 1_000_000
        if deadline_ms is None:
            deadline_ms = now_ms + ORDER_TIMEOUT_MS
        # 最后一段只等到原来的超时点，重复投递不会延长支付窗口。
        delivery_time_ms = min(now_ms + delay_ms, deadline_ms)
        await exchange.publish(
            Message(
                json.dumps(order_id).encode("utf-8"),
                content_type="application/json",
                delivery_mode=DeliveryMode.PERSISTENT,
                headers={
                    "x-opt-delivery-time": delivery_time_ms,
                    DEADLINE_HEADER: deadline_ms,
                    STEP_HEADER: step,
                },
            ),
            routing_key=routing_key,
            timeout=5,
        )
        return delivery_time_ms
