from fastapi import APIRouter, HTTPException, status

from ..schema.trade_order import CreateOrderRequest, OrderDetails
from ..service.trade_service import OrderNotFound, create_order, get_order
from .dependencies import DatabaseSession, OrderID

router = APIRouter(tags=["交易服务"])


@router.post("/orders", status_code=status.HTTP_201_CREATED)
async def place_order(body: CreateOrderRequest, session: DatabaseSession) -> OrderDetails:
    return await create_order(session, body.amount_cents)


@router.get("/orders/{order_id}")
async def order_details(order_id: OrderID, session: DatabaseSession) -> OrderDetails:
    try:
        return await get_order(session, order_id)
    except OrderNotFound as exc:
        raise HTTPException(status_code=404, detail="订单不存在") from exc
