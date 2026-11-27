# Novel 中间件一键启动指南

## 1. 准备本地环境变量文件

在项目根目录执行：

```powershell
Copy-Item .env.example .env
```

打开 `.env`（已在 `.gitignore` 中忽略，不会提交到 Git），填入你的真实密码与大模型 API Key：
- `DB_HOST` / `DB_PASSWORD`（指向你的 MySQL 8 实例，本机 Docker 可用 `127.0.0.1` 或 `host.docker.internal`）
- `REDIS_HOST` / `REDIS_PASSWORD`（指向你的 Redis 7 实例）
- `AI_API_KEY`（硅基流动 / DeepSeek / 通义千问等 OpenAI 兼容 Key）

## 2. 初始化 XXL-JOB 数据库表

在你的 MySQL (`<YOUR_DB_HOST>:3306`) 中执行项目自带的 SQL 脚本：
- `doc/sql/xxl-job.sql`（会自动创建 `xxl_job` 库与调度表）

## 3. 一键启动 RabbitMQ + Elasticsearch (含 IK) + XXL-JOB Admin

如果你在本机 Docker 运行：

```powershell
docker compose --env-file .env -f docker/docker-compose.yml up -d --build
```

如果你打算把 `docker/` 目录传到独立中间件主机或虚拟机里跑，只需将 `.env` 里的 `RABBITMQ_HOST`、`ES_URI`、`XXL_JOB_ADMIN_ADDRESSES` 改为对应主机地址即可。

## 4. 验证中间件是否全部就绪

1. **RabbitMQ 管理台**：浏览器打开 `http://localhost:15672`（默认账号 `novel` / `novel123456`，检查右上角 Virtual host 是否已自动创建 `novel`）。
2. **Elasticsearch + IK 分词器**：
   ```powershell
   curl http://localhost:9200/_cat/plugins?v
   ```
   看到 `analysis-ik` 即安装成功；随后按 `doc/es/book.http` 创建 `book` 索引：
   ```powershell
   curl -X PUT "http://localhost:9200/book" -H "Content-Type: application/json" --data-binary "@doc/es/book.http"
   ```
   *(提示：`doc/es/book.http` 第一行是 `PUT /book`，用 IDEA HTTP Client 直接点击运行，或去掉第一行用 curl 提交。)*
3. **XXL-JOB 调度中心**：浏览器打开 `http://localhost:8080/xxl-job-admin`（默认账号 `admin` / `123456`）。

## 5. 在 IntelliJ IDEA 中加载 `.env` 启动后端

- 推荐在 IDEA 安装 **EnvFile** 插件，或在 Run/Debug Configuration 的 `Environment variables` 中导入根目录 `.env`；
- 需要开启全链路中间件时，将 `.env` 中的 `ES_ENABLED`、`AMQP_ENABLED`、`XXL_JOB_ENABLED` 设为 `true` 即可。
