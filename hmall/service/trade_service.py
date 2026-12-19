from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ..model import OrderStatus, PayOrder, PayStatus, TradeOrder
from ..schema.trade_order import OrderDetails


class OrderNotFound(Exception):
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
