import asyncio
from aio_pika import ExchangeType, Message
from basic.mq_config.rabbitmq import connect_rabbitmq

async def main() -> None:
    connection = await connect_rabbitmq()
    # RabbitMQ 把无法路由的消息退回时，让 await exchange.publish(...) 抛出异常。
    async with connection, connection.channel(on_return_raises=True) as channel:
        # 定义 exchange
        topic = await channel.declare_exchange("test.topic", ExchangeType.TOPIC,durable=True)
        direct = await channel.declare_exchange("test.direct", ExchangeType.DIRECT,durable=True)

        # 定义队列
        queue1 = await channel.declare_queue("test.queue1",durable=True)
        queue2 = await channel.declare_queue("test.queue2",durable=True)

        # 绑定队列到 exchange
        await queue1.bind(topic,"#.queue1")
        await queue2.bind(topic,"#")

        await queue1.bind(direct,"queue1")
        await queue2.bind(direct,"queue2")

        # 发布消息
        await topic.publish(Message("direct 消息".encode("utf-8")),routing_key="queue1")
        await topic.publish(Message("topic 消息".encode("utf-8")),routing_key="test.queue2")
        await direct.publish(Message("direct 消息".encode("utf-8")),routing_key="queue1")
        await direct.publish(Message("direct 消息".encode("utf-8")),routing_key="queue2")

if __name__ == "__main__":
    asyncio.run(main())
