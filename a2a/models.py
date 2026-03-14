"""
A2A (Agent-to-Agent) Protocol Models
基于 Google A2A Protocol 规范
"""
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Union
from pydantic import BaseModel, Field, HttpUrl


class AgentSkill(BaseModel):
    """Agent 技能定义"""
    id: str = Field(description="技能唯一标识")
    name: str = Field(description="技能名称")
    description: str = Field(description="技能描述")
    tags: List[str] = Field(default_factory=list, description="技能标签")
    examples: List[str] = Field(default_factory=list, description="使用示例")
    inputSchema: Optional[Dict[str, Any]] = Field(default=None, description="输入参数Schema")
    outputSchema: Optional[Dict[str, Any]] = Field(default=None, description="输出参数Schema")


class AgentProvider(BaseModel):
    """Agent 提供者信息"""
    organization: str = Field(description="组织名称")
    url: Optional[HttpUrl] = Field(default=None, description="组织URL")


class AgentAuthentication(BaseModel):
    """Agent 认证配置"""
    schemes: List[str] = Field(default_factory=list, description="认证方案")
    credentials: Optional[str] = Field(default=None, description="凭证信息")


class AgentCapabilities(BaseModel):
    """Agent 能力声明"""
    streaming: bool = Field(default=False, description="是否支持流式响应")
    pushNotifications: bool = Field(default=False, description="是否支持推送通知")
    stateTransitionHistory: bool = Field(default=False, description="是否支持状态历史")


class AgentCard(BaseModel):
    """
    Agent Card - Agent 的元数据描述
    
    根据 A2A 协议规范，每个 Agent 必须暴露一个 Agent Card
    用于其他 Agent 发现和调用
    """
    name: str = Field(description="Agent 名称")
    description: str = Field(description="Agent 描述")
    url: HttpUrl = Field(description="Agent 端点URL")
    version: str = Field(description="Agent 版本")
    
    # 可选字段
    provider: Optional[AgentProvider] = Field(default=None, description="提供者信息")
    documentationUrl: Optional[HttpUrl] = Field(default=None, description="文档URL")
    capabilities: AgentCapabilities = Field(
        default_factory=AgentCapabilities,
        description="能力声明"
    )
    authentication: Optional[AgentAuthentication] = Field(
        default=None,
        description="认证配置"
    )
    defaultInputModes: List[str] = Field(
        default_factory=lambda: ["text"],
        description="默认输入模式"
    )
    defaultOutputModes: List[str] = Field(
        default_factory=lambda: ["text"],
        description="默认输出模式"
    )
    skills: List[AgentSkill] = Field(default_factory=list, description="技能列表")


class TaskState(str, Enum):
    """任务状态"""
    SUBMITTED = "submitted"
    WORKING = "working"
    INPUT_REQUIRED = "input_required"
    COMPLETED = "completed"
    CANCELED = "canceled"


class TextPart(BaseModel):
    """文本消息部分"""
    type: str = Field(default="text", const=True)
    text: str = Field(description="文本内容")


class DataPart(BaseModel):
    """数据消息部分"""
    type: str = Field(default="data", const=True)
    data: Dict[str, Any] = Field(description="数据内容")


class FilePart(BaseModel):
    """文件消息部分"""
    type: str = Field(default="file", const=True)
    file: Dict[str, Any] = Field(description="文件信息")


MessagePart = Union[TextPart, DataPart, FilePart]


class Message(BaseModel):
    """A2A 消息"""
    role: str = Field(description="消息角色: user/agent")
    parts: List[MessagePart] = Field(description="消息部分")
    timestamp: datetime = Field(default_factory=datetime.now)


class Artifact(BaseModel):
    """任务产出物"""
    name: Optional[str] = Field(default=None, description="产出物名称")
    description: Optional[str] = Field(default=None, description="产出物描述")
    parts: List[MessagePart] = Field(description="产出物内容")
    index: int = Field(default=0, description="产出物索引")
    append: Optional[bool] = Field(default=None, description="是否追加")
    lastChunk: Optional[bool] = Field(default=None, description="是否最后一块")
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="元数据")


class Task(BaseModel):
    """A2A 任务"""
    id: str = Field(description="任务ID")
    sessionId: Optional[str] = Field(default=None, description="会话ID")
    status: TaskState = Field(default=TaskState.SUBMITTED, description="任务状态")
    artifacts: List[Artifact] = Field(default_factory=list, description="产出物列表")
    history: List[Message] = Field(default_factory=list, description="消息历史")
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="元数据")


class TaskSendParams(BaseModel):
    """发送任务参数"""
    id: Optional[str] = Field(default=None, description="任务ID")
    sessionId: Optional[str] = Field(default=None, description="会话ID")
    message: Message = Field(description="消息")
    acceptedOutputModes: Optional[List[str]] = Field(default=None, description="接受的输出模式")
    pushNotification: Optional[Dict[str, Any]] = Field(default=None, description="推送通知配置")
    historyLength: Optional[int] = Field(default=None, description="历史长度")
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="元数据")


class TaskQueryParams(BaseModel):
    """查询任务参数"""
    id: str = Field(description="任务ID")
    historyLength: Optional[int] = Field(default=None, description="历史长度")


class TaskIdParams(BaseModel):
    """任务ID参数"""
    id: str = Field(description="任务ID")
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="元数据")


class SendTaskRequest(BaseModel):
    """发送任务请求"""
    jsonrpc: str = Field(default="2.0", const=True)
    id: Union[str, int] = Field(description="请求ID")
    method: str = Field(default="tasks/send", const=True)
    params: TaskSendParams = Field(description="请求参数")


class SendTaskResponse(BaseModel):
    """发送任务响应"""
    jsonrpc: str = Field(default="2.0", const=True)
    id: Union[str, int] = Field(description="请求ID")
    result: Optional[Task] = Field(default=None, description="任务结果")
    error: Optional[Dict[str, Any]] = Field(default=None, description="错误信息")


class AgentQuery(BaseModel):
    """Agent 查询条件"""
    name: Optional[str] = Field(default=None, description="Agent 名称")
    capability: Optional[str] = Field(default=None, description="能力关键词")
    skill_id: Optional[str] = Field(default=None, description="技能ID")
