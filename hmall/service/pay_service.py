from datetime import UTC, datetime

from aio_pika.exceptions import AMQPException
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from ..config.database import DEMO_WALLET_ID
from ..model import PayOrder, PayStatus, Wallet
from ..schema.pay_order import PaymentResult
from ..schema.wallet import WalletBalance
from .pay_publisher import publish_pay_success


class PayOrderNotFound(Exception):
    pass


class PayOrderClosed(Exception):
    pass


class InsufficientBalance(Exception):
    pass


class PayNotificationFailed(Exception):
    def __init__(self, order_id: int):
        self.order_id = order_id
        super().__init__(order_id)


async def get_wallet_balance(session: AsyncSession) -> WalletBalance:
    wallet = await session.get_one(Wallet, DEMO_WALLET_ID)
    return WalletBalance.model_validate(wallet)


async def try_pay_order_by_balance(session: AsyncSession, pay_order_id: int) -> PaymentResult:
    async with session.begin():
        payment = await session.get(PayOrder, pay_order_id, with_for_update=True)
        if payment is None:
            raise PayOrderNotFound
        if payment.status == PayStatus.CLOSED:
            raise PayOrderClosed

        order_id = payment.order_id
        if payment.status == PayStatus.PENDING:
            # 只有成功将状态从 PENDING 改为 PAID 的请求可以扣款。
            payment_update = await session.execute(
                update(PayOrder)
                .where(PayOrder.id == pay_order_id, PayOrder.status == PayStatus.PENDING)
                .values(status=PayStatus.PAID, paid_at=datetime.now(UTC).replace(tzinfo=None))
            )
            if payment_update.rowcount == 1:
                amount_cents = payment.amount_cents
                wallet_update = await session.execute(
                    update(Wallet)
                    .where(Wallet.id == DEMO_WALLET_ID, Wallet.balance_cents >= amount_cents)
                    .values(balance_cents=Wallet.balance_cents - amount_cents)
                )
                if wallet_update.rowcount == 0:
                    # 保留钱包不存在时的异常，余额不足则回滚支付状态。
                    await session.get_one(Wallet, DEMO_WALLET_ID)
                    raise InsufficientBalance

    # 余额和支付单提交后再通知交易服务。投递失败时重试此接口即可补发。
    try:
        await publish_pay_success(order_id)
    except (AMQPException, OSError) as exc:
        raise PayNotificationFailed(order_id) from exc

    return PaymentResult(
        pay_order_id=pay_order_id,
        order_id=order_id,
        pay_status=PayStatus.PAID,
        notification_status="published",
    )
