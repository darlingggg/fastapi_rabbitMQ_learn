from datetime import datetime
from enum import StrEnum

from sqlalchemy import BigInteger, DateTime, ForeignKey, String
from sqlalchemy.orm import Mapped, mapped_column

from .base import Base


class PayStatus(StrEnum):
    PENDING = "pending"
    PAID = "paid"
    CLOSED = "closed"


class PayOrder(Base):
    __tablename__ = "pay_order"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    order_id: Mapped[int] = mapped_column(ForeignKey("trade_order.id"), unique=True)
    amount_cents: Mapped[int]
    status: Mapped[str] = mapped_column(String(20), default=PayStatus.PENDING)
    paid_at: Mapped[datetime | None] = mapped_column(DateTime)
