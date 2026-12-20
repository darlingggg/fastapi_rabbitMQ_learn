from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch
from uuid import uuid4

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractQueue
from aio_pika.exchange import Exchange
from pamqp.commands import Basic

from hmall.service import pay_publisher


class PublishPaySuccessTests(IsolatedAsyncioTestCase):
    async def test_receives_broker_ack(self) -> None:
        async def declare_test_topology(
            channel: AbstractChannel,
        ) -> tuple[AbstractExchange, AbstractQueue]:
            exchange = await channel.declare_exchange(
                f"test.pay.{uuid4().hex}", ExchangeType.TOPIC, auto_delete=True
            )
            queue = await channel.declare_queue(exclusive=True)
            await queue.bind(exchange, routing_key=pay_publisher.PAY_ROUTING_KEY)
            return exchange, queue

        real_publish = Exchange.publish

        async def publish_and_check_ack(exchange: Exchange, *args, **kwargs):
            # 调用真实的 publish，检查 RabbitMQ 返回的生产者确认帧。
            confirmation = await real_publish(exchange, *args, **kwargs)
            self.assertIsInstance(confirmation, Basic.Ack)
            return confirmation

        with (
            patch.object(pay_publisher, "declare_payment_topology", new=declare_test_topology),
            patch.object(
                Exchange, "publish", autospec=True, side_effect=publish_and_check_ack
            ) as publish,
        ):
            await pay_publisher.publish_pay_success(order_id=1)

        publish.assert_awaited_once()
