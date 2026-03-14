# ID 52 雷达站终极形态：Multi-Agent 内容生产工厂架构设计

> **Tier-1 Global Architecture** | Temporal + Dapr + A2A Protocol + MCP

---

## 1. 架构愿景

构建一个 24×7 运行的 Ambient Agent 系统，实现抖音/小红书/私域三平台的内容自动化生产流水线。系统具备以下核心能力：

- **Durable Execution**: 基于 Temporal Workflows，Agent 崩溃后可自动恢复，任务永不丢失
- **Agent 自治协作**: 基于 Dapr Agents 实现 Pub/Sub 通信，支持 Service-to-Service 调用
- **A2A 协议兼容**: Agent Card 自动发现机制，支持异构 Agent 互联互通
- **故障隔离**: 单 Agent 故障不影响整体系统，内置熔断机制

---

## 2. 核心组件架构

```mermaid
flowchart TB
    subgraph "Temporal Orchestration Layer"
        TS[Temporal Server]
        TW[ContentFactoryWorkflow]
        SA[ScoutActivity]
        CA[CreateActivity]
        DA[DistActivity]
    end

    subgraph "Dapr Runtime Layer"
        DS[Dapr Sidecar]
        PS[Pub/Sub Component]
        SB[State Store]
        SC[Service Invocation]
    end

    subgraph "Agent Fleet"
        Scout[ScoutAgent<br/>侦察Agent]
        Creator[CreatorAgent<br/>生成Agent]
        Dist[DistributorAgent<br/>分发Agent]
    end

    subgraph "A2A Discovery"
        AR[Agent Registry]
        AC[Agent Cards]
    end

    subgraph "External APIs"
        MCP[MCP Server]
        Doubao[豆包 API]
        Qwen[千问 API]
        DY[抖音 API]
        XHS[小红书 API]
    end

    TS --> TW
    TW --> SA
    TW --> CA
    TW --> DA
    
    SA --> DS
    CA --> DS
    DA --> DS
    
    DS --> PS
    DS --> SB
    DS --> SC
    
    PS --> Scout
    PS --> Creator
    PS --> Dist
    
    Scout --> AR
    Creator --> AR
    Dist --> AR
    
    Scout --> MCP
    Creator --> Doubao
    Creator --> Qwen
    Dist --> DY
    Dist --> XHS
```

---

## 3. Agent 职责定义

### 3.1 ScoutAgent（侦察 Agent）

**职责**: 热点发现、趋势分析、竞品监控

**输入**: 平台选择、关键词、监控周期
**输出**: 热点报告、趋势数据、内容建议

**A2A Agent Card**:
```json
{
  "name": "scout-agent",
  "version": "1.0.0",
  "capabilities": ["trend_discovery", "competitor_analysis", "hotspot_tracking"],
  "endpoint": "http://scout-agent:8001",
  "skills": [
    {
      "id": "discover_trends",
      "name": "Discover Trends",
      "description": "Analyze platform trends and discover hot topics",
      "inputSchema": {"platform": "string", "keywords": ["string"]},
      "outputSchema": {"trends": [{"topic": "string", "score": "number"}]}
    }
  ]
}
```

### 3.2 CreatorAgent（生成 Agent）

**职责**: 内容生成、文案创作、多媒体处理

**输入**: 热点数据、内容策略、风格偏好
**输出**: 文案内容、图片提示词、视频脚本

**A2A Agent Card**:
```json
{
  "name": "creator-agent",
  "version": "1.0.0",
  "capabilities": ["content_generation", "copywriting", "script_writing"],
  "endpoint": "http://creator-agent:8002",
  "skills": [
    {
      "id": "generate_content",
      "name": "Generate Content",
      "description": "Generate platform-optimized content based on trends",
      "inputSchema": {"trend": "object", "platform": "string"},
      "outputSchema": {"content": "string", "hashtags": ["string"]}
    }
  ]
}
```

### 3.3 DistributorAgent（分发 Agent）

**职责**: 多平台发布、定时调度、数据回采

**输入**: 内容数据、发布计划、平台配置
**输出**: 发布状态、链接数据、互动指标

**A2A Agent Card**:
```json
{
  "name": "distributor-agent",
  "version": "1.0.0",
  "capabilities": ["multi_platform_publish", "schedule_post", "metrics_collect"],
  "endpoint": "http://distributor-agent:8003",
  "skills": [
    {
      "id": "publish_content",
      "name": "Publish Content",
      "description": "Publish content to specified platform",
      "inputSchema": {"content": "string", "platform": "string", "schedule": "datetime"},
      "outputSchema": {"post_id": "string", "url": "string", "status": "string"}
    }
  ]
}
```

---

## 4. Temporal Workflow 设计

### 4.1 主工作流: ContentProductionWorkflow

```mermaid
sequenceDiagram
    participant Client
    participant Temporal
    participant Scout as ScoutActivity
    participant Creator as CreateActivity
    participant Dist as DistActivity
    participant Dapr

    Client->>Temporal: Start Workflow
    Temporal->>Scout: Execute ScoutActivity
    Scout->>Dapr: Pub: scout.task
    Dapr->>ScoutAgent: Process
    ScoutAgent-->>Dapr: Result
    Dapr-->>Scout: Return
    Scout-->>Temporal: TrendReport

    alt Scout Success
        Temporal->>Creator: Execute CreateActivity
        Creator->>Dapr: Pub: creator.task
        Dapr->>CreatorAgent: Process
        CreatorAgent-->>Dapr: Content
        Dapr-->>Creator: Return
        Creator-->>Temporal: ContentData
        
        alt Creator Success
            Temporal->>Dist: Execute DistActivity
            Dist->>Dapr: Pub: distributor.task
            Dapr->>DistributorAgent: Process
            DistributorAgent-->>Dapr: Result
            Dapr-->>Dist: Return
            Dist-->>Temporal: PublishResult
        else Creator Failed
            Temporal->>Temporal: Retry/Compensate
        end
    else Scout Failed
        Temporal->>Temporal: Retry/Compensate
    end
```

### 4.2 容错机制

| 故障模式 | 处理策略 | Temporal 特性 |
|---------|---------|--------------|
| Activity 超时 | 指数退避重试 | RetryPolicy |
| Agent 崩溃 | 工作流暂停，Agent 恢复后继续 | Event Sourcing |
| 网络中断 | 自动重试，状态持久化 | Durable Execution |
| 业务异常 | Saga 补偿，死信队列 | Compensation |
| 长时间等待 | 定时器 + 信号机制 | Timer & Signal |

---

## 5. Dapr 集成设计

### 5.1 Pub/Sub 消息流

```yaml
# Dapr Component: pubsub.yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: agent-pubsub
spec:
  type: pubsub.redis
  version: v1
  metadata:
  - name: redisHost
    value: localhost:6379
  - name: redisPassword
    value: ""
```

### 5.2 State Store 配置

```yaml
# Dapr Component: statestore.yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: agent-state
spec:
  type: state.redis
  version: v1
  metadata:
  - name: redisHost
    value: localhost:6379
```

### 5.3 订阅配置

```yaml
# Dapr Subscription: subscription.yaml
apiVersion: dapr.io/v1alpha1
kind: Subscription
metadata:
  name: scout-subscription
spec:
  pubsubname: agent-pubsub
  topic: scout.task
  route: /scout/process
```

---

## 6. A2A 协议实现

### 6.1 Agent Card 发现流程

```mermaid
flowchart LR
    A[Client Agent] -->|1. Discovery| B[Agent Registry]
    B -->|2. Query| C[Scout Agent]
    B -->|2. Query| D[Creator Agent]
    B -->|2. Query| E[Dist Agent]
    C -->|3. Return Card| B
    D -->|3. Return Card| B
    E -->|3. Return Card| B
    B -->|4. Cards| A
    A -->|5. Invoke| F[Selected Agent]
```

### 6.2 Agent Card 端点

每个 Agent 暴露以下标准端点：

| 端点 | 方法 | 描述 |
|-----|------|------|
| `/.well-known/agent.json` | GET | 获取 Agent Card |
| `/a2a/tasks/send` | POST | 发送任务 |
| `/a2a/tasks/{id}/status` | GET | 查询任务状态 |
| `/a2a/tasks/{id}/cancel` | POST | 取消任务 |

---

## 7. MCP 协议集成

### 7.1 MCP Server 配置

```yaml
# mcp-config.yaml
mcp_servers:
  doubao:
    command: python
    args: ["-m", "mcp_server_doubao"]
    env:
      DOUBAO_API_KEY: ${DOUBAO_API_KEY}
  
  qwen:
    command: python
    args: ["-m", "mcp_server_qwen"]
    env:
      QWEN_API_KEY: ${QWEN_API_KEY}
```

### 7.2 MCP Tool 调用流程

```mermaid
sequenceDiagram
    participant Agent
    participant MCP as MCP Client
    participant Server as MCP Server
    participant API as External API

    Agent->>MCP: Call Tool
    MCP->>Server: JSON-RPC Request
    Server->>API: HTTP Request
    API-->>Server: Response
    Server-->>MCP: Tool Result
    MCP-->>Agent: Return Result
```

---

## 8. 熔断与降级机制

### 8.1 熔断器配置

```python
# Circuit Breaker Configuration
CIRCUIT_BREAKER_CONFIG = {
    "failure_threshold": 5,      # 5次失败后熔断
    "recovery_timeout": 30,       # 30秒后尝试恢复
    "half_open_max_calls": 3,     # 半开状态最多3次试探
}
```

### 8.2 熔断状态流转

```mermaid
stateDiagram-v2
    [*] --> Closed: 初始化
    Closed --> Open: 失败次数 >= 阈值
    Open --> HalfOpen: 超时后
    HalfOpen --> Closed: 成功 > 阈值
    HalfOpen --> Open: 失败
```

---

## 9. 部署架构

```mermaid
flowchart TB
    subgraph "Kubernetes Cluster"
        subgraph "Temporal Namespace"
            TServer[Temporal Server]
            TWorker[Temporal Worker Pod]
        end
        
        subgraph "Dapr System"
            DSidecar[Dapr Sidecar]
            DControl[Dapr Control Plane]
        end
        
        subgraph "Agent Services"
            ScoutPod[ScoutAgent Pod]
            CreatorPod[CreatorAgent Pod]
            DistPod[DistributorAgent Pod]
        end
        
        subgraph "Data Layer"
            Redis[(Redis)]
            PostgreSQL[(PostgreSQL)]
        end
    end
    
    TServer --> TWorker
    TWorker --> DSidecar
    DSidecar --> ScoutPod
    DSidecar --> CreatorPod
    DSidecar --> DistPod
    DSidecar --> Redis
    TServer --> PostgreSQL
```

---

## 10. 监控与可观测性

### 10.1 指标采集

| 指标类型 | 采集方式 | 存储 |
|---------|---------|------|
| Workflow 指标 | Temporal SDK | Prometheus |
| Agent 指标 | Dapr Metrics | Prometheus |
| 业务指标 | Custom Metrics | InfluxDB |
| 日志 | Structured Logging | Loki |
| 追踪 | OpenTelemetry | Jaeger |

### 10.2 告警规则

```yaml
# alert-rules.yaml
groups:
  - name: agent_alerts
    rules:
      - alert: AgentHighFailureRate
        expr: rate(agent_task_failures_total[5m]) > 0.1
        for: 5m
        annotations:
          summary: "Agent failure rate is high"
```

---

## 11. 本地开发环境启动

```bash
# 1. 启动 Temporal Server
temporal server start-dev

# 2. 启动 Dapr Sidecar
dapr run --app-id scout-agent --app-port 8001 --dapr-http-port 3501

# 3. 启动 Redis (Dapr State/PubSub)
docker run -d -p 6379:6379 redis:latest

# 4. 启动各 Agent
python -m agents.scout_agent
python -m agents.creator_agent
python -m agents.distributor_agent

# 5. 启动 Temporal Worker
python -m workflows.content_factory_worker

# 6. 触发工作流
python -m client.trigger_workflow
```

---

## 12. 技术栈总结

| 组件 | 技术选型 | 用途 |
|-----|---------|------|
| Workflow Engine | Temporal | Durable Execution |
| Service Mesh | Dapr | Agent Communication |
| Agent Protocol | A2A | Agent Discovery & Invocation |
| Tool Protocol | MCP | External API Integration |
| Message Queue | Redis Pub/Sub | Async Messaging |
| State Store | Redis | State Persistence |
| Language | Python 3.11+ | Implementation |

---

*文档版本: v1.0.0*  
*最后更新: 2026-02-27*
