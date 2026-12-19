from sqlalchemy.orm import Mapped, mapped_column

from .base import Base


class Wallet(Base):
    __tablename__ = "wallet"

    id: Mapped[int] = mapped_column(primary_key=True)
    balance_cents: Mapped[int]
