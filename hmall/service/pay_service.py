from datetime import UTC, datetime

from aio_pika.exceptions import AMQPException
from sqlalchemy.ext.asyncio import AsyncSession

from ..config.database import DEMO_WALLET_ID
from ..model import PayOrder, PayStatus, Wallet
from ..schema.pay_order import PaymentResult
from ..schema.wallet import WalletBalance
from .pay_publisher import publish_pay_success


class PayOrderNotFound(Exception):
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
        # 同一支付单上的并发请求会依次获得行锁，只有第一次扣余额。
        payment = await session.get(PayOrder, pay_order_id, with_for_update=True)
        if payment is None:
            raise PayOrderNotFound

        order_id = payment.order_id
        if payment.status == PayStatus.PENDING:
            wallet = await session.get_one(Wallet, DEMO_WALLET_ID, with_for_update=True)
            if wallet.balance_cents < payment.amount_cents:
                raise InsufficientBalance
            wallet.balance_cents -= payment.amount_cents
            payment.status = PayStatus.PAID
            payment.paid_at = datetime.now(UTC).replace(tzinfo=None)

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
