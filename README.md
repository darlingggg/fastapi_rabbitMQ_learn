# RabbitMQ FastAPI 入门 Demo

对应黑马程序员课程第 8 集的 `simple.queue` 收发示例。Java 的 `RabbitTemplate` 发送示例对应 FastAPI 的 `POST /messages` 和 `mq_config`，`@RabbitListener` 对应 `mq_config` 中的消息处理函数。[课程视频](https://www.bilibili.com/video/BV1mN4y1Z7t9?p=8)

## 运行

1. 在项目根目录执行 `uv sync`。启动 RabbitMQ，在管理界面的 **Queues and Streams** 中为目标 vhost 创建 `simple.queue`。
2. 本机默认使用 `amqp://guest:guest@127.0.0.1:5672/`。如果使用课程里的 `/hmall` vhost，在下面两个 PowerShell 窗口分别设置连接地址。`%2Fhmall` 表示 vhost `/hmall`，请替换成自己的账号、密码和主机地址。

   ```powershell
   $env:RABBITMQ_URL = 'amqp://用户名:密码@主机地址:5672/%2Fhmall'
   ```

3. 第一个终端启动消费者，第二个终端启动 FastAPI。

   ```powershell
   uv run python -m mq_demo.consumer
   ```

   ```powershell
   uv run uvicorn main:app --reload
   ```

4. 在 `test/test_main.http` 中执行 `POST /messages`，也可以用 [Swagger UI](http://127.0.0.1:8000/docs) 发送 `{"message": "hello, fastapi rabbitmq!"}`。接口返回 `202` 后，在消费者终端查看 `消费者收到消息：hello, fastapi rabbitmq!`。
