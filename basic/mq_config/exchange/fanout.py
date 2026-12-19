from aio_pika import Message,ExchangeType

from basic.mq_config.rabbitmq import SIMPLE_QUEUE, connect_rabbitmq


async def publish_message(text: str) -> None:
    # 连接RabbitMQ
    connection = await connect_rabbitmq()
    async with connection:
        # 创建一个频道用于 声明队列、发消息、收消息和 ACK
        channel = await connection.channel(on_return_raises=True)
        # 创建指定交换机，如果存在即复用
        exchange = await channel.declare_exchange("hmall.fanout", ExchangeType.FANOUT,durable=True)
        # 默认交换机根据 routing_key 把消息路由到同名队列。
        await exchange.publish(
            Message(text.encode("utf-8")),
            # routing_key=SIMPLE_QUEUE,
            routing_key="", #  fanout 交换机会忽略 routing_key 因为这个是广播，但是需要指定为空，不然方法报错
            timeout=5,
        )
