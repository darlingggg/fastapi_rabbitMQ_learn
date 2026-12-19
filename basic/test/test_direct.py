import asyncio
from basic.mq_config.exchange.direct import publish_message

def main() -> None:
    asyncio.run(publish_message("YELLOW","yellow"))
    print(f"已发送Direct消息：YELLOW。routing_key: yellow")


if __name__ == "__main__":
    main()
