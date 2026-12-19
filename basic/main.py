from aio_pika.exceptions import AMQPException
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel

from basic.mq_config.publisher import publish_message
from basic.mq_config.rabbitmq import SIMPLE_QUEUE

app = FastAPI()


class PublishRequest(BaseModel):
    message: str


@app.get("/")
async def root():
    return {"message": "Hello World"}


@app.get("/hello/{name}")
async def say_hello(name: str):
    return {"message": f"Hello {name}"}


@app.post("/messages", status_code=status.HTTP_202_ACCEPTED)
async def send_message(body: PublishRequest):
    try:
        await publish_message(body.message)
    except (AMQPException, OSError) as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"投递失败，请检查 RabbitMQ 连接和 {SIMPLE_QUEUE} 队列。",
        ) from exc

    return {"queue": SIMPLE_QUEUE, "status": "published"}
