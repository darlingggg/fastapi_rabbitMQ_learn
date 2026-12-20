import os
import asyncio
import aio_pika
from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange, AbstractQueue

PAY_EXCHANGE = "pay.topic"
PAY_ROUTING_KEY = "pay.success"
TRADE_PAY_QUEUE = "mark.order.pay.queue"
ORDER_CHECK_EXCHANGE = "trade.delay.direct"
ORDER_CHECK_ROUTING_KEY = "delay.order.query"
ORDER_CHECK_QUEUE = "trade.delay.order.queue"


async def connect_rabbitmq(
    timeout: int = 1,
    max_attempts: int = 3,
    delay: int = 1,
    multiplier: int = 2,
) -> AbstractConnection:
    if max_attempts < 1:
        raise ValueError("max_attempts 必须至少为 1")

    url = os.getenv("RABBITMQ_URL", "amqp://hmall:123@127.0.0.1:25672/%2Fhmall")
    attempt = 1
    while True:
        try:
            return await aio_pika.connect(url, timeout=timeout)
        except Exception as e:
            if attempt == max_attempts:
                raise e
            await asyncio.sleep(delay * multiplier ** (attempt - 1))
            attempt += 1


async def declare_payment_topology(
    channel: AbstractChannel,
) -> tuple[AbstractExchange, AbstractQueue]:
    exchange = await channel.declare_exchange(PAY_EXCHANGE, ExchangeType.TOPIC, durable=True)
    queue = await channel.declare_queue(TRADE_PAY_QUEUE, durable=True)
    await queue.bind(exchange, routing_key=PAY_ROUTING_KEY)
    return exchange, queue


async def declare_order_check_topology(
    channel: AbstractChannel, queue_name: str = ORDER_CHECK_QUEUE
) -> tuple[AbstractExchange, AbstractQueue, str]:
    exchange = await channel.declare_exchange(
        ORDER_CHECK_EXCHANGE, ExchangeType.DIRECT, durable=True
    )
    # RabbitMQ 4.4 的原生延迟投递由目标仲裁队列处理。
    queue = await channel.declare_queue(
        queue_name, durable=True, arguments={"x-queue-type": "quorum"}
    )
    # 测试队列使用独立路由键，避免把测试消息投到业务队列。
    routing_key = ORDER_CHECK_ROUTING_KEY if queue_name == ORDER_CHECK_QUEUE else queue_name
    await queue.bind(exchange, routing_key=routing_key)
    return exchange, queue, routing_key
