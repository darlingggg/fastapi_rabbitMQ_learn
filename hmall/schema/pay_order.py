from typing import Literal

from pydantic import BaseModel

from ..model import PayStatus


class PaymentResult(BaseModel):
    pay_order_id: int
    order_id: int
    pay_status: PayStatus
    notification_status: Literal["published"]
