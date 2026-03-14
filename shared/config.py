"""
共享配置 - ID 52 雷达站终极形态
"""
import os
from typing import List, Optional
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """应用配置"""
    
    # App
    APP_NAME: str = "content-factory-agent"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = False
    
    # Temporal
    TEMPORAL_HOST: str = "localhost:7233"
    TEMPORAL_NAMESPACE: str = "content-factory"
    TEMPORAL_TASK_QUEUE: str = "content-factory-queue"
    
    # Dapr
    DAPR_HTTP_PORT: int = 3500
    DAPR_GRPC_PORT: int = 50001
    DAPR_PUBSUB_NAME: str = "agent-pubsub"
    DAPR_STATE_STORE: str = "agent-state"
    
    # Redis
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379
    REDIS_PASSWORD: Optional[str] = None
    
    # Agent Ports
    SCOUT_AGENT_PORT: int = 8001
    CREATOR_AGENT_PORT: int = 8002
    DISTRIBUTOR_AGENT_PORT: int = 8003
    
    # Agent Registry
    AGENT_REGISTRY_URL: str = "http://localhost:8000"
    
    # API Keys
    DOUBAO_API_KEY: Optional[str] = None
    QWEN_API_KEY: Optional[str] = None
    
    # MCP Servers
    MCP_DOUBAO_SERVER: str = "mcp_server_doubao"
    MCP_QWEN_SERVER: str = "mcp_server_qwen"
    
    # Circuit Breaker
    CB_FAILURE_THRESHOLD: int = 5
    CB_RECOVERY_TIMEOUT: int = 30
    CB_HALF_OPEN_MAX_CALLS: int = 3
    
    # Retry Policy
    RETRY_MAX_ATTEMPTS: int = 3
    RETRY_INITIAL_INTERVAL: float = 1.0
    RETRY_MAX_INTERVAL: float = 60.0
    RETRY_BACKOFF_MULTIPLIER: float = 2.0
    
    # Timeouts
    ACTIVITY_TIMEOUT: int = 300  # 5 minutes
    WORKFLOW_TIMEOUT: int = 3600  # 1 hour
    
    # Logging
    LOG_LEVEL: str = "INFO"
    LOG_FORMAT: str = "json"
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"


# 全局配置实例
settings = Settings()


# Agent 端点配置
AGENT_ENDPOINTS = {
    "scout": f"http://localhost:{settings.SCOUT_AGENT_PORT}",
    "creator": f"http://localhost:{settings.CREATOR_AGENT_PORT}",
    "distributor": f"http://localhost:{settings.DISTRIBUTOR_AGENT_PORT}",
}


# Pub/Sub 主题配置
PUBSUB_TOPICS = {
    "scout_task": "scout.task",
    "scout_result": "scout.result",
    "creator_task": "creator.task",
    "creator_result": "creator.result",
    "distributor_task": "distributor.task",
    "distributor_result": "distributor.result",
    "workflow_events": "workflow.events",
}
