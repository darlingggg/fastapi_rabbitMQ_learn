from aio_pika import Message,ExchangeType

from basic.mq_config.rabbitmq import connect_rabbitmq


async def publish_message(text: str,routing_key:str) -> None:
    # 连接RabbitMQ
    connection = await connect_rabbitmq()
    async with connection:
        # 创建一个频道用于 声明队列、发消息、收消息和 ACK
        channel = await connection.channel(on_return_raises=True)
        # 创建指定交换机，如果存在即复用
        exchange = await channel.declare_exchange("hmall.topic", ExchangeType.TOPIC,durable=True)
        # 默认交换机根据 routing_key 把消息路由到同名队列。
        await exchange.publish(
            Message(text.encode("utf-8")),
            routing_key=routing_key, # 指定需要发送的消息队列的topic,支持通配符 * 代指一个单词，# 就是0或多个
            timeout=5,
        )
