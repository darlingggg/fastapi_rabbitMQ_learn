from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api.pay import router as pay_router
from .api.trade import router as trade_router
from .config.database import engine, init_database


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        await init_database()
        yield
    finally:
        await engine.dispose()


app = FastAPI(title="黑马商城 RabbitMQ 支付示例", lifespan=lifespan)
app.include_router(trade_router)
app.include_router(pay_router)
