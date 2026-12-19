import json

from aio_pika import DeliveryMode, Message

from ..config.rabbitmq import PAY_ROUTING_KEY, connect_rabbitmq, declare_payment_topology


async def publish_pay_success(order_id: int) -> None:
    connection = await connect_rabbitmq()
    async with connection, connection.channel(on_return_raises=True) as channel:
        # 先保证交换机和绑定存在，交易服务离线时消息也可以进入队列。
        exchange, _ = await declare_payment_topology(channel)
        await exchange.publish(
            Message(
                body=json.dumps(order_id).encode("utf-8"),
                content_type="application/json",
                content_encoding="utf-8",
                delivery_mode=DeliveryMode.PERSISTENT,
            ),
            routing_key=PAY_ROUTING_KEY,
            mandatory=True,
            timeout=5,
        )
