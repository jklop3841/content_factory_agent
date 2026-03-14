"""
共享数据模型 - ID 52 雷达站终极形态
"""
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Union
from pydantic import BaseModel, Field


class TaskStatus(str, Enum):
    """任务状态枚举"""
    PENDING = "pending"
    SUBMITTED = "submitted"
    WORKING = "working"
    INPUT_REQUIRED = "input_required"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"


class Platform(str, Enum):
    """支持的平台"""
    DOUYIN = "douyin"
    XIAOHONGSHU = "xiaohongshu"
    PRIVATE = "private"


class TrendData(BaseModel):
    """趋势数据模型"""
    topic: str = Field(description="热点话题")
    score: float = Field(description="热度分数 0-100")
    keywords: List[str] = Field(default_factory=list, description="相关关键词")
    source: str = Field(description="数据来源")
    discovered_at: datetime = Field(default_factory=datetime.now)
    metadata: Dict[str, Any] = Field(default_factory=dict)


class TrendReport(BaseModel):
    """趋势报告模型"""
    request_id: str = Field(description="请求ID")
    platform: Platform = Field(description="目标平台")
    trends: List[TrendData] = Field(default_factory=list)
    analysis: str = Field(default="", description="趋势分析摘要")
    recommendations: List[str] = Field(default_factory=list)
    generated_at: datetime = Field(default_factory=datetime.now)


class ContentPiece(BaseModel):
    """内容片段模型"""
    title: str = Field(description="内容标题")
    body: str = Field(description="内容正文")
    hashtags: List[str] = Field(default_factory=list)
    images: List[str] = Field(default_factory=list, description="图片URL列表")
    video_script: Optional[str] = Field(default=None, description="视频脚本")
    style: str = Field(default="casual", description="内容风格")
    target_platform: Platform = Field(description="目标平台")
    metadata: Dict[str, Any] = Field(default_factory=dict)


class ContentPackage(BaseModel):
    """内容包模型"""
    request_id: str = Field(description="请求ID")
    trend_report_id: str = Field(description="关联的趋势报告ID")
    contents: List[ContentPiece] = Field(default_factory=list)
    generated_at: datetime = Field(default_factory=datetime.now)
    expires_at: Optional[datetime] = Field(default=None)


class PublishConfig(BaseModel):
    """发布配置模型"""
    platform: Platform = Field(description="发布平台")
    schedule_time: Optional[datetime] = Field(default=None, description="定时发布时间")
    auto_publish: bool = Field(default=True, description="是否自动发布")
    target_audience: Optional[str] = Field(default=None, description="目标受众")


class PublishResult(BaseModel):
    """发布结果模型"""
    request_id: str = Field(description="请求ID")
    content_id: str = Field(description="内容ID")
    platform: Platform = Field(description="发布平台")
    post_id: Optional[str] = Field(default=None, description="平台帖子ID")
    url: Optional[str] = Field(default=None, description="发布链接")
    status: TaskStatus = Field(default=TaskStatus.PENDING)
    published_at: Optional[datetime] = Field(default=None)
    metrics: Dict[str, Any] = Field(default_factory=dict)
    error_message: Optional[str] = Field(default=None)


class AgentTask(BaseModel):
    """Agent任务模型"""
    task_id: str = Field(description="任务ID")
    agent_type: str = Field(description="Agent类型")
    status: TaskStatus = Field(default=TaskStatus.PENDING)
    input_data: Dict[str, Any] = Field(default_factory=dict)
    output_data: Dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=datetime.now)
    updated_at: datetime = Field(default_factory=datetime.now)
    retry_count: int = Field(default=0)
    error_message: Optional[str] = Field(default=None)


class WorkflowInput(BaseModel):
    """工作流输入模型"""
    request_id: str = Field(description="请求ID")
    platform: Platform = Field(default=Platform.DOUYIN)
    keywords: List[str] = Field(default_factory=list)
    content_style: str = Field(default="casual")
    auto_publish: bool = Field(default=True)
    schedule_time: Optional[datetime] = Field(default=None)


class WorkflowResult(BaseModel):
    """工作流结果模型"""
    request_id: str = Field(description="请求ID")
    success: bool = Field(default=False)
    trend_report: Optional[TrendReport] = Field(default=None)
    content_package: Optional[ContentPackage] = Field(default=None)
    publish_results: List[PublishResult] = Field(default_factory=list)
    completed_at: datetime = Field(default_factory=datetime.now)
    error_message: Optional[str] = Field(default=None)
