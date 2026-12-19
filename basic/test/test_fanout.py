import asyncio
from basic.mq_config.exchange.fanout import publish_message



def main() -> None:
    asyncio.run(publish_message("fanout 消息"))
    print(f"已发送fanout消息。")


if __name__ == "__main__":
    main()
