from pydantic import BaseModel, ConfigDict


class WalletBalance(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    balance_cents: int
