import json

from aio_pika import DeliveryMode, Message
from aio_pika.exceptions import DeliveryError, PublishError

from ..config.rabbitmq import PAY_ROUTING_KEY, connect_rabbitmq, declare_payment_topology


async def publish_pay_success(order_id: int) -> None:
    connection = await connect_rabbitmq()
    async with connection, connection.channel(
        publisher_confirms=True, # 这个是默认开启的
        on_return_raises=True,
    ) as channel:
        # 确保 交换机 跟 队列 存在
        exchange, _ = await declare_payment_topology(channel)

        try:
            # 当前逐条确认就是类似 correlated 如果改成同步阻塞的话就是类比 simple
            """
            confirmation 成功时是 Basic.Ack 对象，主要看两个属性：
            delivery_tag	当前 Channel 上的消息序号。
            multiple	False 只确认这个序号。True 确认截至这个序号的所有待确认消息。
            比如 delivery_tag=3, multiple=True，就是确认第 3 条及之前所有还在等待确认的消息。
            """
            confirmation = await exchange.publish(
                Message(
                    body=json.dumps(order_id).encode("utf-8"),
                    content_type="application/json",
                    delivery_mode=DeliveryMode.PERSISTENT,
                ),
                routing_key=PAY_ROUTING_KEY,
                mandatory=True,
                timeout=5,
            )
        except PublishError:
            print("消息无法路由到任何队列")
            raise
        except DeliveryError:
            print("RabbitMQ 返回 NACK 或 Reject")
            raise
        except TimeoutError:
            print("等待 RabbitMQ 确认超时，投递结果未知")
            raise
        else:
            print(f"收到 RabbitMQ 的 ACK：{confirmation}")
