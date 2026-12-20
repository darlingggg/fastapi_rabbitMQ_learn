# FastAPI RabbitMQ 学习项目

- `basic/` 是入门练习，包含简单队列、Work Queue、Fanout、Direct、Topic 和 JSON 消息示例。
- `hmall/` 是商城余额支付案例。支付服务扣减余额并更新支付单，交易消费者通过 RabbitMQ 接到通知后更新业务订单。全程使用本地练习数据。[第 16 集「改造业务代码」](https://www.bilibili.com/video/BV1mN4y1Z7t9?p=16)

商城代码按职责存放在 `api/`、`service/`、`model/`、`schema/`、`config/`、`consumer/` 和 `test/`。`model/` 每张表有一个 SQLAlchemy 模型文件，`schema/` 定义 FastAPI 接口的 Pydantic 请求和响应类型。

## 商城余额支付

```text
POST /pay-orders/{pay_order_id}/pay
  → 支付服务提交 MySQL 事务（扣钱包余额、更新支付单）
  → pay.topic ── pay.success ──▶ mark.order.pay.queue
  → 交易消费者读取订单 ID、更新交易订单、ACK
```

### 启动依赖

在项目根目录运行 `uv sync`。RabbitMQ 连接在 `hmall/config/rabbitmq.py` 中配置；当前 Docker 映射为本机 `25672`，vhost 为 `/hmall`。需要换连接时，在 API 和消费者终端都设置 `RABBITMQ_URL`，例如 `amqp://用户名:密码@127.0.0.1:25672/%2Fhmall`。

如果已经有 MySQL，在自己的实例里创建练习数据库，再把下列地址中的账号、密码和端口换成自己的值。API 第一次启动会创建三张表，并为练习钱包存入 `100000` 分。

```sql
CREATE DATABASE IF NOT EXISTS hmall_rabbitmq CHARACTER SET utf8mb4;
```

```powershell
$env:HMALL_DATABASE_URL = 'mysql+aiomysql://用户名:密码@127.0.0.1:3306/hmall_rabbitmq?charset=utf8mb4'
```

也可以用单独的 Docker MySQL 实例，下面的学习环境参数与项目默认连接一致。数据库数据保存在 `hmall-mysql-data` 卷中。

```powershell
docker run -d --name hmall-mysql -p 127.0.0.1:3307:3306 --mount source=hmall-mysql-data,target=/var/lib/mysql -e MYSQL_ROOT_PASSWORD=local-root-demo -e MYSQL_DATABASE=hmall_rabbitmq -e MYSQL_USER=hmall -e MYSQL_PASSWORD=hmall mysql:8.4
```

### 观察队列怎样参与支付

1. 用 `uv run uvicorn hmall.main:app --port 8001` 启动 API。
2. 在 [hmall/test/test_hmall.http](hmall/test/test_hmall.http) 依次执行创建订单和余额支付。再查询订单。消费者还没启动时，`pay_status` 已是 `paid`，`order_status` 仍是 `pending_payment`，RabbitMQ 的 `mark.order.pay.queue` 中会有待消费消息。
3. 在另一终端运行 `uv run python -m hmall.trade_consumer`。再次查询订单，`order_status` 变成 `paid`，队列消息也会被确认。

支付接口返回 `202` 表示支付成功且消息已投递，订单状态由消费者更新。如果支付后消息投递结果无法确认，接口返回 `503`，可重试同一支付单来补发通知。重复请求只扣一次余额，重复消息也只更新一次订单状态。

从 [pay_service.py](hmall/service/pay_service.py) 可以看到支付事务的提交位置，在 [pay_publisher.py](hmall/service/pay_publisher.py) 和 [rabbitmq.py](hmall/config/rabbitmq.py) 看消息和绑定，在 [trade_consumer.py](hmall/consumer/trade_consumer.py) 看订单更新和 ACK 的顺序。[业务改造参考](https://blog.afyke.com/%E4%B8%AD%E9%97%B4%E9%94%AE/mq/rabbitmq/rabbitmq%E5%9F%BA%E7%A1%80)

## 入门练习

启动 `uv run uvicorn basic.main:app --reload`，在 `basic/test/test_main.http` 发送消息。基础 `simple.queue` 仍需在 RabbitMQ 管理界面创建。[第 8 集「Java 客户端快速入门」](https://www.bilibili.com/video/BV1mN4y1Z7t9?p=8)

```powershell
uv run python -c "import asyncio; from basic.mq_config.consumers.consumer1 import main; asyncio.run(main())"
```

其他练习依照脚本使用对应队列，可以用模块方式从项目根目录运行，例如 `uv run python -m basic.test.run_workers` 或 `uv run python -m basic.test.test_topic`。
