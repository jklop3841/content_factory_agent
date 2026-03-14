"""
Agent Registry - A2A Agent 注册与发现服务
"""
import logging
from typing import Dict, List, Optional
from datetime import datetime
import httpx
from .models import AgentCard, AgentQuery

logger = logging.getLogger(__name__)


class AgentRegistry:
    """
    Agent 注册表
    
    管理 Agent 的注册、发现和心跳
    """
    
    def __init__(self):
        self._agents: Dict[str, AgentCard] = {}
        self._agent_health: Dict[str, datetime] = {}
        self._client = httpx.AsyncClient(timeout=10.0)
    
    async def register(self, agent_card: AgentCard) -> bool:
        """
        注册 Agent
        
        Args:
            agent_card: Agent Card
            
        Returns:
            bool: 是否注册成功
        """
        try:
            # 验证 Agent Card
            if not agent_card.name or not agent_card.url:
                logger.error("Invalid AgentCard: name and url are required")
                return False
            
            # 验证 Agent 是否可达
            try:
                agent_card_url = f"{str(agent_card.url).rstrip('/')}/.well-known/agent.json"
                response = await self._client.get(agent_card_url)
                response.raise_for_status()
                logger.debug(f"Agent {agent_card.name} is reachable")
            except Exception as e:
                logger.warning(f"Agent {agent_card.name} may not be reachable: {e}")
            
            # 注册 Agent
            self._agents[agent_card.name] = agent_card
            self._agent_health[agent_card.name] = datetime.now()
            
            logger.info(f"Agent registered: {agent_card.name} at {agent_card.url}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to register agent: {e}")
            return False
    
    def unregister(self, agent_name: str) -> bool:
        """
        注销 Agent
        
        Args:
            agent_name: Agent 名称
            
        Returns:
            bool: 是否注销成功
        """
        if agent_name in self._agents:
            del self._agents[agent_name]
            del self._agent_health[agent_name]
            logger.info(f"Agent unregistered: {agent_name}")
            return True
        return False
    
    def get_agent(self, agent_name: str) -> Optional[AgentCard]:
        """
        获取 Agent Card
        
        Args:
            agent_name: Agent 名称
            
        Returns:
            Optional[AgentCard]: Agent Card 或 None
        """
        return self._agents.get(agent_name)
    
    def list_agents(self) -> List[str]:
        """
        列出所有已注册的 Agent
        
        Returns:
            List[str]: Agent 名称列表
        """
        return list(self._agents.keys())
    
    def get_all_agents(self) -> Dict[str, AgentCard]:
        """
        获取所有 Agent
        
        Returns:
            Dict[str, AgentCard]: Agent 字典
        """
        return self._agents.copy()
    
    def query_agents(self, query: AgentQuery) -> List[AgentCard]:
        """
        查询 Agent
        
        Args:
            query: 查询条件
            
        Returns:
            List[AgentCard]: 匹配的 Agent 列表
        """
        results = []
        
        for agent in self._agents.values():
            # 按名称过滤
            if query.name and query.name.lower() not in agent.name.lower():
                continue
            
            # 按能力过滤
            if query.capability:
                has_capability = False
                for skill in agent.skills:
                    if (query.capability.lower() in skill.id.lower() or
                        query.capability.lower() in skill.name.lower() or
                        query.capability.lower() in skill.description.lower()):
                        has_capability = True
                        break
                if not has_capability:
                    continue
            
            # 按技能ID过滤
            if query.skill_id:
                has_skill = any(
                    skill.id == query.skill_id for skill in agent.skills
                )
                if not has_skill:
                    continue
            
            results.append(agent)
        
        return results
    
    def find_agents_by_skill(self, skill_id: str) -> List[AgentCard]:
        """
        根据技能ID查找 Agent
        
        Args:
            skill_id: 技能ID
            
        Returns:
            List[AgentCard]: 匹配的 Agent 列表
        """
        return [
            agent for agent in self._agents.values()
            if any(skill.id == skill_id for skill in agent.skills)
        ]
    
    def update_health(self, agent_name: str):
        """
        更新 Agent 健康状态
        
        Args:
            agent_name: Agent 名称
        """
        if agent_name in self._agents:
            self._agent_health[agent_name] = datetime.now()
    
    def get_unhealthy_agents(self, timeout_seconds: int = 60) -> List[str]:
        """
        获取不健康的 Agent
        
        Args:
            timeout_seconds: 超时秒数
            
        Returns:
            List[str]: 不健康的 Agent 名称列表
        """
        now = datetime.now()
        unhealthy = []
        
        for name, last_health in self._agent_health.items():
            elapsed = (now - last_health).total_seconds()
            if elapsed > timeout_seconds:
                unhealthy.append(name)
        
        return unhealthy
    
    async def health_check(self) -> Dict[str, bool]:
        """
        健康检查所有 Agent
        
        Returns:
            Dict[str, bool]: Agent 健康状态
        """
        results = {}
        
        for name, agent in self._agents.items():
            try:
                agent_card_url = f"{str(agent.url).rstrip('/')}/.well-known/agent.json"
                response = await self._client.get(agent_card_url)
                results[name] = response.status_code == 200
                if results[name]:
                    self.update_health(name)
            except Exception:
                results[name] = False
        
        return results
    
    async def close(self):
        """关闭注册表"""
        await self._client.aclose()


# 全局注册表实例
_registry: Optional[AgentRegistry] = None


def get_registry() -> AgentRegistry:
    """获取全局注册表实例"""
    global _registry
    if _registry is None:
        _registry = AgentRegistry()
    return _registry


def reset_registry():
    """重置注册表（用于测试）"""
    global _registry
    _registry = None
