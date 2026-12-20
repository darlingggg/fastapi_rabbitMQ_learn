from time import time_ns

from aio_pika.exceptions import AMQPException
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ..model import OrderStatus, PayOrder, PayStatus, TradeOrder
from ..schema.trade_order import OrderDetails
from .order_check_publisher import ORDER_CHECK_DELAYS_MS, publish_order_check


class OrderNotFound(Exception):
    pass


class OrderCheckPublishFailed(Exception):
    pass


def describe_order(order: TradeOrder, payment: PayOrder) -> OrderDetails:
    return OrderDetails(
        order_id=order.id,
        amount_cents=order.amount_cents,
        order_status=OrderStatus(order.status),
        pay_order_id=payment.id,
        pay_status=PayStatus(payment.status),
        order_paid_at=order.paid_at,
        payment_paid_at=payment.paid_at,
    )


async def create_order(session: AsyncSession, amount_cents: int) -> OrderDetails:
    async with session.begin():
        order = TradeOrder(amount_cents=amount_cents)
        session.add(order)
        await session.flush()
        payment = PayOrder(order_id=order.id, amount_cents=amount_cents)
        session.add(payment)
        await session.flush()
        # 首条检查消息确认后才提交，发送失败时一起回滚订单和支付单。
        try:
            await publish_order_check(order.id, ORDER_CHECK_DELAYS_MS[0])
        except (AMQPException, OSError) as exc:
            raise OrderCheckPublishFailed from exc
        return describe_order(order, payment)


async def get_order(session: AsyncSession, order_id: int) -> OrderDetails:
    result = await session.execute(
        select(TradeOrder, PayOrder).join(PayOrder).where(TradeOrder.id == order_id)
    )
    row = result.one_or_none()
    if row is None:
        raise OrderNotFound
    order, payment = row
    return describe_order(order, payment)


async def check_order_timeout(session: AsyncSession, order_id: int, deadline_ms: int) -> bool:
    """返回 True 表示这笔订单的延迟检查已经结束。"""
    async with session.begin():
        # 和支付服务锁定同一行，避免关单和扣款同时成功。
        payment = await session.scalar(
            select(PayOrder).where(PayOrder.order_id == order_id).with_for_update()
        )
        if payment is None:
            return True
        order = await session.get(TradeOrder, order_id, with_for_update=True)
        if order is None or order.status != OrderStatus.PENDING_PAYMENT:
            return True
        if payment.status == PayStatus.PAID:
            order.status = OrderStatus.PAID
            order.paid_at = payment.paid_at
            return True
        if time_ns() // 1_000_000 < deadline_ms:
            return False
        order.status = OrderStatus.CANCELLED
        payment.status = PayStatus.CLOSED
        return True


async def mark_order_pay_success(session: AsyncSession, order_id: int) -> bool:
    async with session.begin():
        # 只更新待支付订单。收到重复消息时保留第一次写入的支付时间。
        result = await session.execute(
            update(TradeOrder)
            .where(TradeOrder.id == order_id, TradeOrder.status == OrderStatus.PENDING_PAYMENT)
            .values(status=OrderStatus.PAID, paid_at=func.utc_timestamp())
        )
        if result.rowcount == 1:
            return True
        if await session.get(TradeOrder, order_id) is None:
            raise OrderNotFound
        return False
