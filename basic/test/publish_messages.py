import argparse
import asyncio

from aio_pika import Message

from basic.mq_config.rabbitmq import connect_rabbitmq


async def publish_messages(queue_name: str, count: int) -> None:
    connection = await connect_rabbitmq()
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        for index in range(1, count + 1):
            text = f"woker message_{index}"
            await channel.default_exchange.publish(
                Message(text.encode("utf-8")),
                routing_key=queue_name,
                mandatory=True,
                timeout=5,
            )


def main() -> None:
    parser = argparse.ArgumentParser(description="向指定的 RabbitMQ 队列发送测试消息")
    parser.add_argument("--queue",  help="目标队列名",default="work.queue")
    parser.add_argument("--count", type=int, help="要发送的消息数量", default=50)
    args = parser.parse_args()
    if not args.queue.strip():
        parser.error("--queue 不能为空")
    if args.count < 1:
        parser.error("--count 必须大于 0")

    asyncio.run(publish_messages(args.queue, args.count))
    print(f"已向 {args.queue} 发送 {args.count} 条消息。")


if __name__ == "__main__":
    main()
