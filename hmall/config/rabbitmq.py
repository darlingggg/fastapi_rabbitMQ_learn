from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractQueue

from basic.mq_config.rabbitmq import connect_rabbitmq as connect_rabbitmq

PAY_EXCHANGE = "pay.topic"
PAY_ROUTING_KEY = "pay.success"
TRADE_PAY_QUEUE = "mark.order.pay.queue"


async def declare_payment_topology(
    channel: AbstractChannel,
) -> tuple[AbstractExchange, AbstractQueue]:
    exchange = await channel.declare_exchange(PAY_EXCHANGE, ExchangeType.TOPIC, durable=True)
    queue = await channel.declare_queue(TRADE_PAY_QUEUE, durable=True)
    await queue.bind(exchange, routing_key=PAY_ROUTING_KEY)
    return exchange, queue
