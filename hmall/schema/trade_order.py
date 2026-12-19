from datetime import datetime

from pydantic import BaseModel, Field

from ..model import OrderStatus, PayStatus


class CreateOrderRequest(BaseModel):
    amount_cents: int = Field(gt=0, le=1_000_000_000, description="订单金额，单位分")


class OrderDetails(BaseModel):
    order_id: int
    amount_cents: int
    order_status: OrderStatus
    pay_order_id: int
    pay_status: PayStatus
    order_paid_at: datetime | None
    payment_paid_at: datetime | None
