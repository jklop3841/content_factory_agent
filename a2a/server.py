"""
A2A Server - Agent-to-Agent Protocol Server Implementation
"""
import logging
from typing import Callable, Dict, Any, Optional, List
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
import uuid
from datetime import datetime

from .models import (
    AgentCard, Task, TaskState, Message, TaskSendParams,
    TextPart, DataPart, SendTaskRequest, SendTaskResponse,
    AgentSkill
)

logger = logging.getLogger(__name__)


class A2AServer:
    """
    A2A 协议服务器
    
    为 Agent 提供 A2A 标准端点
    """
    
    def __init__(
        self,
        agent_card: AgentCard,
        task_handler: Optional[Callable[[Task], Task]] = None
    ):
        self.agent_card = agent_card
        self.task_handler = task_handler
        self._tasks: Dict[str, Task] = {}
        self._app = FastAPI(title=f"A2A Server - {agent_card.name}")
        self._setup_routes()
    
    def _setup_routes(self):
        """设置路由"""
        
        @self._app.get("/.well-known/agent.json")
        async def get_agent_card():
            """Agent Card 端点 - A2A 发现"""
            return self.agent_card.model_dump(exclude_none=True)
        
        @self._app.post("/a2a/tasks/send")
        async def send_task(request: Request):
            """发送任务端点"""
            try:
                data = await request.json()
                
                # 处理 JSON-RPC 格式
                if "jsonrpc" in data:
                    req = SendTaskRequest(**data)
                    params = req.params
                else:
                    # 直接参数格式
                    params = TaskSendParams(**data)
                
                # 创建任务
                task_id = params.id or str(uuid.uuid4())
                task = Task(
                    id=task_id,
                    sessionId=params.sessionId,
                    status=TaskState.SUBMITTED,
                    history=[params.message] if params.message else [],
                    metadata=params.metadata
                )
                
                # 存储任务
                self._tasks[task_id] = task
                
                logger.info(f"Task created: {task_id}")
                
                # 如果有任务处理器，异步处理
                if self.task_handler:
                    try:
                        task.status = TaskState.WORKING
                        task = await self.task_handler(task)
                    except Exception as e:
                        logger.error(f"Task handler error: {e}")
                        task.status = TaskState.CANCELED
                else:
                    # 默认处理：直接完成
                    task.status = TaskState.COMPLETED
                    task.artifacts.append(self._create_default_artifact(task))
                
                # 更新任务
                self._tasks[task_id] = task
                
                # 返回 JSON-RPC 格式响应
                if "jsonrpc" in data:
                    return SendTaskResponse(
                        id=data.get("id", "1"),
                        result=task
                    ).model_dump(exclude_none=True)
                
                return task.model_dump(exclude_none=True)
                
            except Exception as e:
                logger.error(f"Send task error: {e}")
                raise HTTPException(status_code=500, detail=str(e))
        
        @self._app.get("/a2a/tasks/{task_id}/status")
        async def get_task_status(task_id: str):
            """获取任务状态端点"""
            task = self._tasks.get(task_id)
            if not task:
                raise HTTPException(status_code=404, detail=f"Task {task_id} not found")
            return task.model_dump(exclude_none=True)
        
        @self._app.post("/a2a/tasks/{task_id}/cancel")
        async def cancel_task(task_id: str):
            """取消任务端点"""
            task = self._tasks.get(task_id)
            if not task:
                raise HTTPException(status_code=404, detail=f"Task {task_id} not found")
            
            if task.status in [TaskState.COMPLETED, TaskState.CANCELED]:
                raise HTTPException(
                    status_code=400,
                    detail=f"Cannot cancel task in {task.status} state"
                )
            
            task.status = TaskState.CANCELED
            self._tasks[task_id] = task
            
            logger.info(f"Task canceled: {task_id}")
            return task.model_dump(exclude_none=True)
        
        @self._app.get("/a2a/tasks")
        async def list_tasks():
            """列出所有任务（用于调试）"""
            return {
                "tasks": [
                    {"id": t.id, "status": t.status, "sessionId": t.sessionId}
                    for t in self._tasks.values()
                ]
            }
    
    def _create_default_artifact(self, task: Task) -> Any:
        """创建默认产出物"""
        from .models import Artifact
        return Artifact(
            name="response",
            parts=[TextPart(text=f"Task {task.id} processed by {self.agent_card.name}")]
        )
    
    def update_task(self, task: Task):
        """更新任务状态"""
        self._tasks[task.id] = task
        logger.debug(f"Task updated: {task.id} -> {task.status}")
    
    def get_task(self, task_id: str) -> Optional[Task]:
        """获取任务"""
        return self._tasks.get(task_id)
    
    def get_app(self) -> FastAPI:
        """获取 FastAPI 应用实例"""
        return self._app
    
    def run(self, host: str = "0.0.0.0", port: int = 8000):
        """运行服务器"""
        import uvicorn
        logger.info(f"Starting A2A Server for {self.agent_card.name} on {host}:{port}")
        uvicorn.run(self._app, host=host, port=port)


def create_agent_card(
    name: str,
    description: str,
    url: str,
    version: str = "1.0.0",
    skills: Optional[List[AgentSkill]] = None,
    **kwargs
) -> AgentCard:
    """
    创建 Agent Card 的便捷函数
    
    Args:
        name: Agent 名称
        description: Agent 描述
        url: Agent URL
        version: 版本号
        skills: 技能列表
        **kwargs: 其他参数
        
    Returns:
        AgentCard: Agent Card 实例
    """
    return AgentCard(
        name=name,
        description=description,
        url=url,
        version=version,
        skills=skills or [],
        **kwargs
    )
