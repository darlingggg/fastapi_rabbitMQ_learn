import asyncio

from aio_pika.abc import AbstractIncomingMessage

from basic.mq_config.rabbitmq import SIMPLE_QUEUE, connect_rabbitmq


async def listen_simple_queue_message(message: AbstractIncomingMessage) -> None:
    # 成功处理后，退出上下文时向 RabbitMQ 确认这条消息。
    async with message.process():
        text = message.body.decode("utf-8")
        print(f"消费者收到消息：{text}", flush=True)

# 手动ack确认消息
# async def listen_simple_queue_message(message: AbstractIncomingMessage) -> None:
#     try:
#         text = message.body.decode("utf-8")
#         print(f"消费者收到消息：{text}", flush=True)
#     except Exception:
#         # 告诉 RabbitMQ：这条消息处理失败，别把它放回原队列。如果改为true就是重新入队
#         await message.reject(requeue=False)
#         raise
#     else:
#         await message.ack()

async def main(queue: str|None = None) -> None:
    need_queue = queue if queue else SIMPLE_QUEUE
    connection = await connect_rabbitmq()
    async with connection:
        channel = await connection.channel()
        # 队列按课程步骤在管理界面创建，这里只检查并监听已有队列。如果是declare_queue 就会进行创建如果有相同名称且配置一致的队列就会复用
        queue = await channel.get_queue(need_queue)
        async with queue.iterator() as messages:
            print(f"正在监听 {need_queue}，按 Ctrl+C 退出。", flush=True)
            async for message in messages:
                await listen_simple_queue_message(message)


if __name__ == "__main__":
    try:
        asyncio.run(main("topic.queue1"))
    except KeyboardInterrupt:
        pass
