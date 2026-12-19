import asyncio

from aio_pika.abc import AbstractConnection, AbstractIncomingMessage

from basic.mq_config.rabbitmq import connect_rabbitmq

QUEUE_NAME = "work.queue"
RESET_COLOR = "\033[0m"


async def handle_message(
    message: AbstractIncomingMessage, worker_name: str, delay: float, color: str
) -> None:
    try:
        text = message.body.decode("utf-8")
        # 模拟处理耗时，等待期间另一个 worker 可以继续处理消息。
        await asyncio.sleep(delay)
        print(f"{color}[{worker_name}] 处理完成：{text}{RESET_COLOR}", flush=True)
    except Exception:
        await message.reject(requeue=False)
        raise
    else:
        await message.ack()


async def run_worker(
    connection: AbstractConnection, worker_name: str, delay: float, color: str,queue:str|None = None
) -> None:
    need_queue = queue if queue else QUEUE_NAME
    async with connection.channel() as channel:
        # 每个 worker 最多保留一条尚未确认的消息。
        await channel.set_qos(prefetch_count=1)
        queue = await channel.declare_queue(need_queue, durable=True)
        async with queue.iterator() as messages:
            print(
                f"{color}[{worker_name}] 正在监听 {need_queue}"
                f"，每条耗时 {delay * 1000:.0f} ms{RESET_COLOR}",
                flush=True,
            )
            async for message in messages:
                await handle_message(message, worker_name, delay, color)


async def main(queue:str|None = None) -> None:
    connection = await connect_rabbitmq()
    async with connection:
        await run_worker(connection, "worker2", delay=0.02, color="\033[32m",queue=queue)


if __name__ == "__main__":
    try:
        asyncio.run(main("topic.queue2"))
    except KeyboardInterrupt:
        pass
