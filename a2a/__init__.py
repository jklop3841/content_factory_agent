"""
A2A (Agent-to-Agent) Protocol Implementation
基于 Google A2A Protocol 规范
"""
from .models import (
    AgentCard,
    AgentSkill,
    AgentProvider,
    AgentAuthentication,
    AgentCapabilities,
    Task,
    TaskState,
    Message,
    TextPart,
    DataPart,
    FilePart,
    Artifact,
    TaskSendParams,
    TaskQueryParams,
    TaskIdParams,
    SendTaskRequest,
    SendTaskResponse,
    AgentQuery,
)
from .client import A2AClient, A2AClientPool, A2AClientError
from .server import A2AServer, create_agent_card
from .registry import AgentRegistry, get_registry

__all__ = [
    # Models
    "AgentCard",
    "AgentSkill",
    "AgentProvider",
    "AgentAuthentication",
    "AgentCapabilities",
    "Task",
    "TaskState",
    "Message",
    "TextPart",
    "DataPart",
    "FilePart",
    "Artifact",
    "TaskSendParams",
    "TaskQueryParams",
    "TaskIdParams",
    "SendTaskRequest",
    "SendTaskResponse",
    "AgentQuery",
    # Client
    "A2AClient",
    "A2AClientPool",
    "A2AClientError",
    # Server
    "A2AServer",
    "create_agent_card",
    # Registry
    "AgentRegistry",
    "get_registry",
]
