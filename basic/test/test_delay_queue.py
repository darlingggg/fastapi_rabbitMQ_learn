import asyncio
from time import monotonic, time_ns
from unittest import IsolatedAsyncioTestCase, main
from uuid import uuid4

from basic.mq_config.delay_queue import declare_delay_queue, publish_delayed_message
from basic.mq_config.rabbitmq import connect_rabbitmq


class DelayQueueTest(IsolatedAsyncioTestCase):
    async def test_delivers_message_at_or_after_scheduled_time(self) -> None:
        text = "订单 1001 到期检查"
        delay_ms = 3000

        async with await connect_rabbitmq() as connection:
            channel = await connection.channel(on_return_raises=True)
            # 每次测试用独立的队列，避免读到其他运行留下的消息。
            queue = await declare_delay_queue(channel, f"test.native.delay.{uuid4().hex}")
            try:
                async with queue.iterator() as messages:
                    started = monotonic()
                    scheduled_from_ms = time_ns() // 1_000_000
                    delivery_time_ms = await publish_delayed_message(
                        channel, text, delay_ms, queue_name=queue.name
                    )
                    message = await asyncio.wait_for(anext(messages), timeout=20)
                    received_at_ms = time_ns() // 1_000_000
                    elapsed = monotonic() - started

                    async with message.process():
                        self.assertEqual(message.body.decode("utf-8"), text)
                        self.assertGreaterEqual(delivery_time_ms, scheduled_from_ms + delay_ms)
                        self.assertGreaterEqual(received_at_ms, delivery_time_ms)
                        print(f"目标延迟 {delay_ms} 毫秒，{elapsed:.2f} 秒后收到 {text}")
            finally:
                await queue.delete(if_unused=False, if_empty=False)


if __name__ == "__main__":
    main()
