import asyncio
from basic.mq_config.publisher import publish_json

def main() -> None:
    data = {"id": 1, "name": "胡歌"}
    asyncio.run(publish_json(data))


if __name__ == "__main__":
    main()
