import os
from collections.abc import AsyncIterator

from sqlalchemy.dialects.mysql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ..model import Base, Wallet

DEMO_WALLET_ID = 1
DEMO_BALANCE_CENTS = 100_000

engine = create_async_engine(
    os.getenv(
        "HMALL_DATABASE_URL",
        "mysql+aiomysql://hmall:hmall@127.0.0.1:3307/hmall_rabbitmq?charset=utf8mb4",
    ),
    pool_pre_ping=True,
)
Session = async_sessionmaker(engine, expire_on_commit=False)


async def init_database() -> None:
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
        # 第二次启动时复用已有钱包，保留之前的扣款记录。
        await connection.execute(
            insert(Wallet)
            .values(id=DEMO_WALLET_ID, balance_cents=DEMO_BALANCE_CENTS)
            .on_duplicate_key_update(id=DEMO_WALLET_ID)
        )


async def get_session() -> AsyncIterator[AsyncSession]:
    async with Session() as session:
        yield session
