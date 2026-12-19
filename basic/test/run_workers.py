import asyncio

from basic.mq_config.consumers.consumer2 import run_worker
from basic.mq_config.rabbitmq import connect_rabbitmq


async def main() -> None:
    connection = await connect_rabbitmq()
    async with connection:
        async with asyncio.TaskGroup() as workers:
            workers.create_task(run_worker(connection, "worker1", 0.02, "\033[36m"))
            workers.create_task(run_worker(connection, "worker2", 0.2, "\033[33m"))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
