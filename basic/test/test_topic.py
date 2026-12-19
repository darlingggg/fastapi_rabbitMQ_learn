import asyncio
from basic.mq_config.exchange.topic import publish_message

def main() -> None:
    asyncio.run(publish_message("china sport","china.sport"))
    print(f"已发送 Topic 消息：CHINA SPORT。routing_key: china.sport")


if __name__ == "__main__":
    main()
