import asyncio
import json
from time import monotonic, time_ns
from unittest import IsolatedAsyncioTestCase, main
from uuid import uuid4

from hmall.config.rabbitmq import connect_rabbitmq, declare_order_check_topology
from hmall.service.order_check_publisher import publish_order_check


class OrderCheckPublisherTest(IsolatedAsyncioTestCase):
    async def test_receives_delayed_order_check(self) -> None:
        order_id = 1001
        delay_ms = 3000

        async with await connect_rabbitmq() as connection:
            channel = await connection.channel()
            _, queue, _ = await declare_order_check_topology(channel, f"test.order.check.{uuid4().hex}")
            try:
                async with queue.iterator() as messages:
                    started = monotonic()
                    delivery_time_ms = await publish_order_check(
                        order_id, delay_ms, queue_name=queue.name
                    )
                    message = await asyncio.wait_for(anext(messages), timeout=20)
                    received_at_ms = time_ns() // 1_000_000
                    elapsed = monotonic() - started

                    async with message.process():
                        self.assertEqual(json.loads(message.body), order_id)
                        # 容许 Windows 和 Docker 时钟之间的毫秒级误差。
                        self.assertGreaterEqual(received_at_ms, delivery_time_ms - 100)
                        print(f"目标延迟 {delay_ms} 毫秒，{elapsed:.2f} 秒后收到订单 {order_id}")
            finally:
                await queue.delete(if_unused=False, if_empty=False)


if __name__ == "__main__":
    main()
