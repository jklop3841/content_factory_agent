# ID 52 雷达站终极形态 - Multi-Agent 内容生产工厂

> 基于 Temporal + Dapr 的 24×7 Ambient Agent 系统

## 架构概览

```mermaid
flowchart TB
    subgraph "Temporal Orchestration"
        TW[ContentProductionWorkflow]
        SA[ScoutActivity]
        CA[CreateActivity]
        DA[DistActivity]
    end

    subgraph "Dapr Runtime"
        DS[Dapr Sidecar]
        PS[Pub/Sub]
        SB[State Store]
    end

    subgraph "Agent Fleet"
        Scout[ScoutAgent<br/>侦察]
        Creator[CreatorAgent<br/>生成]
        Dist[DistributorAgent<br/>分发]
    end

    subgraph "External APIs"
        MCP[MCP Server]
        Doubao[豆包 API]
        Qwen[千问 API]
        DY[抖音 API]
        XHS[小红书 API]
    end

    TW --> SA --> DS --> Scout --> MCP
    TW --> CA --> DS --> Creator --> Doubao
    TW --> DA --> DS --> Dist --> DY
```

## 核心特性

- **Durable Execution**: Temporal Workflows 保证任务永不丢失
- **Agent 自治**: Dapr Pub/Sub 实现 Agent 间松耦合通信
- **A2A 协议**: Agent Card 自动发现机制
- **熔断保护**: 单 Agent 故障不影响整体系统
- **MCP 集成**: 统一调用外部 AI 服务

## 快速开始

### 1. 环境准备

```bash
# 安装依赖
pip install -r requirements.txt

# 启动 Temporal Server
temporal server start-dev

# 启动 Redis
docker run -d -p 6379:6379 redis:latest
```

### 2. 启动 Agent

```bash
# 终端 1: 启动 Scout Agent
python main.py scout

# 终端 2: 启动 Creator Agent
python main.py creator

# 终端 3: 启动 Distributor Agent
python main.py distributor

# 终端 4: 启动 Temporal Worker
python main.py worker
```

### 3. 触发工作流

```bash
# 终端 5: 触发内容生产
python main.py produce --platform douyin --keywords "AI,科技" --auto-publish
```

## Docker Compose 部署

```bash
# 启动所有服务
docker-compose up -d

# 查看日志
docker-compose logs -f temporal-worker

# 停止服务
docker-compose down
```

## 项目结构

```
content_factory_agent/
├── agents/                 # Agent 实现
│   ├── scout_agent.py     # 侦察 Agent
│   ├── creator_agent.py   # 生成 Agent
│   └── distributor_agent.py  # 分发 Agent
├── workflows/             # Temporal Workflows
│   ├── content_factory.py # 主工作流
│   ├── activities.py      # Activity 实现
│   └── worker.py          # Worker 启动器
├── a2a/                   # A2A 协议实现
│   ├── models.py          # 数据模型
│   ├── client.py          # A2A 客户端
│   ├── server.py          # A2A 服务器
│   └── registry.py        # Agent 注册表
├── mcp/                   # MCP 协议实现
│   └── client.py          # MCP 客户端
├── shared/                # 共享组件
│   ├── models.py          # 数据模型
│   ├── config.py          # 配置
│   └── circuit_breaker.py # 熔断器
├── client/                # 工作流客户端
│   └── workflow_client.py
├── main.py                # 主入口
├── docker-compose.yml     # Docker Compose 配置
└── README.md              # 本文件
```

## API 端点

### Scout Agent (Port 8001)

| 端点 | 方法 | 描述 |
|-----|------|------|
| `/.well-known/agent.json` | GET | A2A Agent Card |
| `/scout/discover` | POST | 发现趋势 |
| `/scout/health` | GET | 健康检查 |

### Creator Agent (Port 8002)

| 端点 | 方法 | 描述 |
|-----|------|------|
| `/.well-known/agent.json` | GET | A2A Agent Card |
| `/creator/generate` | POST | 生成内容 |
| `/creator/copywriting` | POST | 生成文案 |
| `/creator/health` | GET | 健康检查 |

### Distributor Agent (Port 8003)

| 端点 | 方法 | 描述 |
|-----|------|------|
| `/.well-known/agent.json` | GET | A2A Agent Card |
| `/distributor/publish` | POST | 发布内容 |
| `/distributor/status/{id}` | GET | 查询发布状态 |
| `/distributor/health` | GET | 健康检查 |

## 容错机制

### 熔断器配置

```python
CIRCUIT_BREAKER_CONFIG = {
    "failure_threshold": 5,      # 5次失败后熔断
    "recovery_timeout": 30,       # 30秒后尝试恢复
    "half_open_max_calls": 3,     # 半开状态最多3次试探
}
```

### 重试策略

| Activity | 最大重试 | 初始间隔 | 退避系数 |
|---------|---------|---------|---------|
| Scout | 3 | 1s | 2.0 |
| Creator | 3 | 2s | 2.0 |
| Distributor | 5 | 1s | 2.0 |

### Saga 补偿

工作流失败时自动执行补偿操作：
1. 清理已生成的内容
2. 撤销已发布的帖子
3. 释放占用的资源

## 监控

### Temporal Web UI

访问 http://localhost:8233 查看工作流执行状态

### 健康检查

```bash
# Scout Agent
curl http://localhost:8001/scout/health

# Creator Agent
curl http://localhost:8002/creator/health

# Distributor Agent
curl http://localhost:8003/distributor/health
```

## 开发指南

### 添加新 Agent

1. 在 `agents/` 目录创建新的 Agent 类
2. 继承 `BaseAgent` 并实现核心方法
3. 注册 A2A Agent Card
4. 添加对应的 Temporal Activity

### 添加新 Workflow

1. 在 `workflows/content_factory.py` 创建 Workflow 类
2. 使用 `@workflow.defn` 装饰器
3. 在 `worker.py` 注册 Workflow

## 许可证

MIT License
