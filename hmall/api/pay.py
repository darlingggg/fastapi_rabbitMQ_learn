from fastapi import APIRouter, HTTPException, status

from ..schema.pay_order import PaymentResult
from ..schema.wallet import WalletBalance
from ..service.pay_service import (
    InsufficientBalance,
    PayNotificationFailed,
    PayOrderClosed,
    PayOrderNotFound,
    get_wallet_balance,
    try_pay_order_by_balance,
)
from .dependencies import DatabaseSession, OrderID

router = APIRouter(tags=["支付服务"])


@router.post("/pay-orders/{pay_order_id}/pay", status_code=status.HTTP_202_ACCEPTED)
async def pay_by_balance(pay_order_id: OrderID, session: DatabaseSession) -> PaymentResult:
    try:
        return await try_pay_order_by_balance(session, pay_order_id)
    except PayOrderNotFound as exc:
        raise HTTPException(status_code=404, detail="支付单不存在") from exc
    except PayOrderClosed as exc:
        raise HTTPException(status_code=409, detail="支付单已关闭") from exc
    except InsufficientBalance as exc:
        raise HTTPException(status_code=409, detail="钱包余额不足") from exc
    except PayNotificationFailed as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "message": "已完成余额支付，投递结果未确认。重试此接口可重新发送通知。",
                "order_id": exc.order_id,
                "pay_order_id": pay_order_id,
                "pay_status": "paid",
            },
        ) from exc


@router.get("/wallet")
async def wallet_balance(session: DatabaseSession) -> WalletBalance:
    return await get_wallet_balance(session)
