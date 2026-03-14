"""
A2A Client - Agent-to-Agent Protocol Client Implementation
"""
import logging
from typing import Optional, Dict, Any, List
import httpx
from .models import (
    AgentCard, Task, TaskSendParams, Message, SendTaskRequest, 
    SendTaskResponse, TaskQueryParams, TaskIdParams
)

logger = logging.getLogger(__name__)


class A2AClientError(Exception):
    """A2A 客户端异常"""
    pass


class A2AClient:
    """
    A2A 协议客户端
    
    用于发现和调用其他 Agent
    """
    
    def __init__(
        self,
        base_url: Optional[str] = None,
        timeout: float = 30.0,
        headers: Optional[Dict[str, str]] = None
    ):
        self.base_url = base_url
        self.timeout = timeout
        self.headers = headers or {}
        self._client = httpx.AsyncClient(
            timeout=timeout,
            headers=self.headers
        )
        self._agent_card_cache: Dict[str, AgentCard] = {}
    
    async def discover_agent(self, agent_url: str) -> AgentCard:
        """
        发现 Agent - 获取 Agent Card
        
        Args:
            agent_url: Agent 基础 URL
            
        Returns:
            AgentCard: Agent 元数据
        """
        # 检查缓存
        if agent_url in self._agent_card_cache:
            logger.debug(f"Using cached AgentCard for {agent_url}")
            return self._agent_card_cache[agent_url]
        
        # 构建 Agent Card URL
        agent_card_url = f"{agent_url.rstrip('/')}/.well-known/agent.json"
        
        try:
            response = await self._client.get(agent_card_url)
            response.raise_for_status()
            
            agent_card = AgentCard(**response.json())
            self._agent_card_cache[agent_url] = agent_card
            
            logger.info(f"Discovered agent: {agent_card.name} at {agent_url}")
            return agent_card
            
        except httpx.HTTPError as e:
            logger.error(f"Failed to discover agent at {agent_url}: {e}")
            raise A2AClientError(f"Agent discovery failed: {e}")
        except Exception as e:
            logger.error(f"Invalid AgentCard from {agent_url}: {e}")
            raise A2AClientError(f"Invalid AgentCard: {e}")
    
    async def send_task(
        self,
        agent_url: str,
        message: Message,
        task_id: Optional[str] = None,
        session_id: Optional[str] = None,
        accepted_output_modes: Optional[List[str]] = None
    ) -> Task:
        """
        发送任务到 Agent
        
        Args:
            agent_url: Agent URL
            message: 消息内容
            task_id: 可选的任务ID
            session_id: 可选的会话ID
            accepted_output_modes: 接受的输出模式
            
        Returns:
            Task: 创建的任务
        """
        params = TaskSendParams(
            id=task_id,
            sessionId=session_id,
            message=message,
            acceptedOutputModes=accepted_output_modes
        )
        
        request = SendTaskRequest(
            id=task_id or "1",
            params=params
        )
        
        task_endpoint = f"{agent_url.rstrip('/')}/a2a/tasks/send"
        
        try:
            response = await self._client.post(
                task_endpoint,
                json=request.model_dump(exclude_none=True)
            )
            response.raise_for_status()
            
            result = response.json()
            
            if "error" in result and result["error"]:
                raise A2AClientError(f"Task creation failed: {result['error']}")
            
            task = Task(**result.get("result", {}))
            logger.info(f"Task sent successfully: {task.id}")
            return task
            
        except httpx.HTTPError as e:
            logger.error(f"Failed to send task to {agent_url}: {e}")
            raise A2AClientError(f"Task send failed: {e}")
    
    async def get_task(
        self,
        agent_url: str,
        task_id: str,
        history_length: Optional[int] = None
    ) -> Task:
        """
        获取任务状态
        
        Args:
            agent_url: Agent URL
            task_id: 任务ID
            history_length: 历史消息长度
            
        Returns:
            Task: 任务信息
        """
        params = {"id": task_id}
        if history_length:
            params["historyLength"] = history_length
        
        task_endpoint = f"{agent_url.rstrip('/')}/a2a/tasks/{task_id}/status"
        
        try:
            response = await self._client.get(task_endpoint, params=params)
            response.raise_for_status()
            
            return Task(**response.json())
            
        except httpx.HTTPError as e:
            logger.error(f"Failed to get task {task_id} from {agent_url}: {e}")
            raise A2AClientError(f"Task query failed: {e}")
    
    async def cancel_task(
        self,
        agent_url: str,
        task_id: str,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Task:
        """
        取消任务
        
        Args:
            agent_url: Agent URL
            task_id: 任务ID
            metadata: 可选的元数据
            
        Returns:
            Task: 更新后的任务
        """
        task_endpoint = f"{agent_url.rstrip('/')}/a2a/tasks/{task_id}/cancel"
        
        try:
            response = await self._client.post(
                task_endpoint,
                json={"id": task_id, "metadata": metadata} if metadata else {"id": task_id}
            )
            response.raise_for_status()
            
            return Task(**response.json())
            
        except httpx.HTTPError as e:
            logger.error(f"Failed to cancel task {task_id} at {agent_url}: {e}")
            raise A2AClientError(f"Task cancel failed: {e}")
    
    def clear_cache(self):
        """清除 Agent Card 缓存"""
        self._agent_card_cache.clear()
        logger.debug("AgentCard cache cleared")
    
    async def close(self):
        """关闭客户端"""
        await self._client.aclose()


class A2AClientPool:
    """
    A2A 客户端池
    
    管理多个 Agent 的连接
    """
    
    def __init__(self):
        self._clients: Dict[str, A2AClient] = {}
        self._agent_cards: Dict[str, AgentCard] = {}
    
    async def register_agent(self, name: str, agent_url: str) -> AgentCard:
        """
        注册 Agent
        
        Args:
            name: Agent 名称
            agent_url: Agent URL
            
        Returns:
            AgentCard: Agent 元数据
        """
        client = A2AClient()
        agent_card = await client.discover_agent(agent_url)
        
        self._clients[name] = client
        self._agent_cards[name] = agent_card
        
        logger.info(f"Registered agent '{name}' at {agent_url}")
        return agent_card
    
    def get_agent_url(self, name: str) -> Optional[str]:
        """获取 Agent URL"""
        card = self._agent_cards.get(name)
        return str(card.url) if card else None
    
    def get_agent_card(self, name: str) -> Optional[AgentCard]:
        """获取 Agent Card"""
        return self._agent_cards.get(name)
    
    def list_agents(self) -> List[str]:
        """列出所有已注册的 Agent"""
        return list(self._agent_cards.keys())
    
    def find_agent_by_capability(self, capability: str) -> List[str]:
        """
        根据能力查找 Agent
        
        Args:
            capability: 能力关键词
            
        Returns:
            List[str]: 匹配的 Agent 名称列表
        """
        matching = []
        for name, card in self._agent_cards.items():
            for skill in card.skills:
                if capability.lower() in skill.id.lower() or \
                   capability.lower() in skill.name.lower() or \
                   capability.lower() in skill.description.lower():
                    matching.append(name)
                    break
        return matching
    
    async def close_all(self):
        """关闭所有客户端连接"""
        for client in self._clients.values():
            await client.close()
        self._clients.clear()
        self._agent_cards.clear()
