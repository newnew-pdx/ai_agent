# SuperBizAgent

基于 Spring Boot、Spring AI、DashScope 和 Milvus 的智能问答与 AIOps Demo。

## Features

- RAG 问答：支持知识库检索、向量化入库和多轮对话
- AIOps 分析：支持告警分析、日志查询、内部文档检索
- Web 界面：内置静态页面，可直接在浏览器中体验
- 文件上传：上传 `txt` 或 `md` 文件后自动向量化

## Tech Stack

- Java 17
- Spring Boot 3.2.0
- Spring AI
- DashScope
- Milvus

## Project Structure

```text
src/main/java/org/example/
├── agent/tool/      # Agent tools
├── client/          # Milvus client factory
├── config/          # Spring configuration
├── constant/        # Constants
├── controller/      # REST API controllers
├── dto/             # DTOs
├── service/         # Chat, RAG, AIOps, vector services
└── tool/            # Utility entrypoints

src/main/resources/
├── application.yml
└── static/          # Frontend assets
```

## API Overview

- `POST /api/chat`：普通对话
- `POST /api/chat_stream`：SSE 流式对话
- `POST /api/ai_ops`：AIOps 分析
- `POST /api/upload`：上传知识库文件
- `POST /api/chat/clear`：清空会话历史
- `POST /api/chat/delete`：删除整个会话
- `GET /api/chat/session/{sessionId}`：查看会话信息
- `GET /milvus/health`：检查 Milvus 状态

## Environment Variables

创建本地环境变量，或参考 `.env.example`：

```bash
export DASHSCOPE_API_KEY=your-dashscope-api-key
```

Windows PowerShell:

```powershell
$env:DASHSCOPE_API_KEY="your-dashscope-api-key"
```

## Configuration

默认服务端口：

```yaml
server:
  port: 9900
```

Milvus 默认连接：

```yaml
milvus:
  host: localhost
  port: 19530
```

上传目录默认是：

```yaml
file:
  upload:
    path: ./uploads
```

## Quick Start

1. 启动向量数据库

```bash
docker compose -f vector-database.yml up -d
```

2. 配置 DashScope Key

```bash
export DASHSCOPE_API_KEY=your-dashscope-api-key
```

3. 启动应用

```bash
mvn clean install
mvn spring-boot:run
```

4. 打开页面

```text
http://localhost:9900
```

## Example Requests

上传文件：

```bash
curl -X POST http://localhost:9900/api/upload \
  -F "file=@document.md"
```

普通对话：

```bash
curl -X POST http://localhost:9900/api/chat \
  -H "Content-Type: application/json" \
  -d '{"Id":"test","Question":"什么是向量数据库？"}'
```

## Notes

- 仓库中不再保存明文 DashScope 密钥
- `target/`、`uploads/`、`volumes/` 等运行产物已被 Git 忽略
- 当前项目可正常编译，但还没有自动化测试用例

## License

MIT
