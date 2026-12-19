import json
import logging

from aio_pika.abc import AbstractIncomingMessage
from sqlalchemy.exc import SQLAlchemyError

from ..config.database import Session, engine
from ..config.rabbitmq import TRADE_PAY_QUEUE, connect_rabbitmq, declare_payment_topology
from ..service.trade_service import OrderNotFound, mark_order_pay_success

logger = logging.getLogger(__name__)


async def listen_pay_success(message: AbstractIncomingMessage) -> None:
    try:
        order_id = json.loads(message.body)
        if type(order_id) is not int or not 0 < order_id < 2**63:
            raise ValueError("消息体必须是正整数订单 ID")
    except ValueError:
        logger.warning("忽略无法解析的支付通知")
        await message.reject(requeue=False)
        return

    try:
        async with Session() as session:
            updated = await mark_order_pay_success(session, order_id)
    except OrderNotFound:
        logger.warning("通知对应的订单 %s 不存在", order_id)
        await message.reject(requeue=False)
    except SQLAlchemyError:
        logger.exception("更新订单 %s 失败", order_id)
        await message.reject(requeue=not message.redelivered)
    else:
        # 更新订单的 MySQL 事务提交后才 ACK。
        await message.ack()
        if updated:
            logger.info("订单 %s 已更新为已支付", order_id)


async def main() -> None:
    try:
        connection = await connect_rabbitmq()
        async with connection, connection.channel() as channel:
            await channel.set_qos(prefetch_count=1)
            _, queue = await declare_payment_topology(channel)
            async with queue.iterator() as messages:
                logger.info("正在监听 %s", TRADE_PAY_QUEUE)
                async for message in messages:
                    await listen_pay_success(message)
    finally:
        await engine.dispose()
