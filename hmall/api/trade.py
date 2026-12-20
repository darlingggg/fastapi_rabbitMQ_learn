from fastapi import APIRouter, HTTPException, status

from ..schema.trade_order import CreateOrderRequest, OrderDetails
from ..service.trade_service import OrderCheckPublishFailed, OrderNotFound, create_order, get_order
from .dependencies import DatabaseSession, OrderID

router = APIRouter(tags=["交易服务"])


@router.post("/orders", status_code=status.HTTP_201_CREATED)
async def place_order(body: CreateOrderRequest, session: DatabaseSession) -> OrderDetails:
    try:
        return await create_order(session, body.amount_cents)
    except OrderCheckPublishFailed as exc:
        raise HTTPException(status_code=503, detail="无法安排订单超时检查，请重试下单") from exc


@router.get("/orders/{order_id}")
async def order_details(order_id: OrderID, session: DatabaseSession) -> OrderDetails:
    try:
        return await get_order(session, order_id)
    except OrderNotFound as exc:
        raise HTTPException(status_code=404, detail="订单不存在") from exc
