import asyncio

from aio_pika.abc import AbstractIncomingMessage

from .rabbitmq import SIMPLE_QUEUE, connect_rabbitmq


async def listen_simple_queue_message(message: AbstractIncomingMessage) -> None:
    # 成功处理后，退出上下文时向 RabbitMQ 确认这条消息。
    async with message.process():
        text = message.body.decode("utf-8")
        print(f"消费者收到消息：{text}", flush=True)


async def main() -> None:
    connection = await connect_rabbitmq()
    async with connection:
        channel = await connection.channel()
        # 队列按课程步骤在管理界面创建，这里只检查并监听已有队列。
        queue = await channel.get_queue(SIMPLE_QUEUE)
        async with queue.iterator() as messages:
            print(f"正在监听 {SIMPLE_QUEUE}，按 Ctrl+C 退出。", flush=True)
            async for message in messages:
                await listen_simple_queue_message(message)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
