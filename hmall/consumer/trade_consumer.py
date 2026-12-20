import asyncio
import json
import logging
from collections.abc import Awaitable, Callable

from aio_pika.abc import AbstractIncomingMessage, AbstractQueue
from aio_pika.exceptions import AMQPException
from sqlalchemy.exc import SQLAlchemyError

from ..config.database import Session, engine
from ..config.rabbitmq import connect_rabbitmq, declare_order_check_topology, declare_payment_topology
from ..service.order_check_publisher import (
    DEADLINE_HEADER,
    ORDER_CHECK_DELAYS_MS,
    STEP_HEADER,
    publish_order_check,
)
from ..service.trade_service import OrderNotFound, check_order_timeout, mark_order_pay_success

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


async def listen_order_check(message: AbstractIncomingMessage) -> None:
    deadline_ms = message.headers.get(DEADLINE_HEADER)
    step = message.headers.get(STEP_HEADER)
    try:
        order_id = json.loads(message.body)
        if (
            type(order_id) is not int
            or not 0 < order_id < 2**63
            or type(deadline_ms) is not int
            or deadline_ms <= 0
            or type(step) is not int
            or step < 0
        ):
            raise ValueError("无效的订单检查消息")
    except ValueError:
        logger.warning("忽略无法解析的订单检查消息")
        await message.reject(requeue=False)
        return

    try:
        async with Session() as session:
            finished = await check_order_timeout(session, order_id, deadline_ms)
        if not finished:
            # 已在队列里的消息可能使用旧的分段编号。
            next_step = min(step + 1, len(ORDER_CHECK_DELAYS_MS) - 1)
            await publish_order_check(
                order_id, ORDER_CHECK_DELAYS_MS[next_step], deadline_ms=deadline_ms, step=next_step
            )
    except (SQLAlchemyError, AMQPException, OSError):
        logger.exception("订单 %s 的延迟检查失败，重新入队", order_id)
        await asyncio.sleep(1)
        await message.nack(requeue=True)
    else:
        # 数据库提交或下一段消息确认后，再确认当前消息。
        await message.ack()


async def consume_queue(
    queue: AbstractQueue, handler: Callable[[AbstractIncomingMessage], Awaitable[None]]
) -> None:
    async with queue.iterator() as messages:
        logger.info("正在监听 %s", queue.name)
        async for message in messages:
            await handler(message)


async def main() -> None:
    try:
        connection = await connect_rabbitmq()
        async with (
            connection,
            connection.channel() as pay_channel,
            connection.channel() as check_channel,
        ):
            await pay_channel.set_qos(prefetch_count=1)
            await check_channel.set_qos(prefetch_count=1)
            _, pay_queue = await declare_payment_topology(pay_channel)
            _, check_queue, _ = await declare_order_check_topology(check_channel)
            async with asyncio.TaskGroup() as consumers:
                consumers.create_task(consume_queue(pay_queue, listen_pay_success))
                consumers.create_task(consume_queue(check_queue, listen_order_check))
    finally:
        await engine.dispose()
