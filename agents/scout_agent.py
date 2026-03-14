"""
ScoutAgent - 侦察 Agent

职责:
- 热点发现与趋势分析
- 竞品监控
- 关键词追踪
- 生成趋势报告

技术特性:
- A2A 协议兼容
- Dapr Pub/Sub 通信
- Temporal Activity 集成
- 熔断机制保护
"""
import asyncio
import logging
from datetime import datetime
from typing import Dict, Any, List, Optional
import random

from fastapi import FastAPI
from dapr.ext.fastapi import DaprApp
from dapr.clients import DaprClient

import sys
sys.path.append("..")

from shared.models import (
    TrendData, TrendReport, Platform, AgentTask, TaskStatus
)
from shared.config import settings, PUBSUB_TOPICS, AGENT_ENDPOINTS
from shared.circuit_breaker import CircuitBreaker, create_circuit_breaker
from a2a import A2AServer, create_agent_card, AgentSkill, Message, TextPart
from mcp import MCPClient

logger = logging.getLogger(__name__)


class ScoutAgent:
    """
    侦察 Agent - 热点发现与趋势分析
    """
    
    def __init__(
        self,
        name: str = "scout-agent",
        port: int = 8001,
        enable_a2a: bool = True,
        enable_dapr: bool = True
    ):
        self.name = name
        self.port = port
        self.enable_a2a = enable_a2a
        self.enable_dapr = enable_dapr
        
        # Dapr 客户端
        self.dapr_client: Optional[DaprClient] = None
        if enable_dapr:
            self.dapr_client = DaprClient()
        
        # MCP 客户端（用于调用 AI 分析）
        self.mcp_client: Optional[MCPClient] = None
        
        # 熔断器
        self.circuit_breaker = create_circuit_breaker(
            name="scout-agent",
            failure_threshold=settings.CB_FAILURE_THRESHOLD,
            recovery_timeout=settings.CB_RECOVERY_TIMEOUT,
            half_open_max_calls=settings.CB_HALF_OPEN_MAX_CALLS
        )
        
        # FastAPI 应用
        self.app = FastAPI(title=f"ScoutAgent - {name}")
        self.dapr_app = DaprApp(self.app)
        
        # A2A 服务器
        self.a2a_server: Optional[A2AServer] = None
        
        # 任务存储
        self._tasks: Dict[str, AgentTask] = {}
        
        self._setup_routes()
    
    def _setup_routes(self):
        """设置路由和订阅"""
        
        # Dapr Pub/Sub 订阅
        if self.enable_dapr:
            @self.dapr_app.subscribe(
                pubsub=settings.DAPR_PUBSUB_NAME,
                topic=PUBSUB_TOPICS["scout_task"]
            )
            async def handle_scout_task(event):
                """处理侦察任务"""
                try:
                    data = event.data
                    logger.info(f"Received scout task: {data.get('task_id')}")
                    
                    result = await self.process_task(data)
                    
                    # 发布结果
                    if self.dapr_client:
                        await self.dapr_client.publish_event(
                            pubsub_name=settings.DAPR_PUBSUB_NAME,
                            topic_name=PUBSUB_TOPICS["scout_result"],
                            data=result
                        )
                    
                    return {"status": "success", "result": result}
                    
                except Exception as e:
                    logger.error(f"Failed to process scout task: {e}")
                    return {"status": "error", "message": str(e)}
        
        # HTTP 端点
        @self.app.post("/scout/discover")
        async def discover_trends_endpoint(request: dict):
            """发现趋势端点"""
            platform = request.get("platform", "douyin")
            keywords = request.get("keywords", [])
            
            try:
                report = await self.circuit_breaker.call(
                    self.discover_trends,
                    Platform(platform),
                    keywords
                )
                return report.model_dump()
            except Exception as e:
                logger.error(f"Discover trends failed: {e}")
                return {"error": str(e)}
        
        @self.app.get("/scout/health")
        async def health_check():
            """健康检查"""
            return {
                "status": "healthy",
                "agent": self.name,
                "circuit_state": self.circuit_breaker.state.value,
                "failure_count": self.circuit_breaker.failure_count
            }
    
    async def process_task(self, task_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        处理侦察任务
        
        Args:
            task_data: 任务数据
            
        Returns:
            Dict[str, Any]: 任务结果
        """
        task_id = task_data.get("task_id", f"scout-{datetime.now().timestamp()}")
        platform = Platform(task_data.get("platform", "douyin"))
        keywords = task_data.get("keywords", [])
        
        logger.info(f"Processing scout task {task_id} for {platform.value}")
        
        # 更新任务状态
        task = AgentTask(
            task_id=task_id,
            agent_type="scout",
            status=TaskStatus.WORKING,
            input_data=task_data
        )
        self._tasks[task_id] = task
        
        try:
            # 执行趋势发现
            report = await self.discover_trends(platform, keywords)
            
            # 更新任务状态
            task.status = TaskStatus.COMPLETED
            task.output_data = report.model_dump()
            task.updated_at = datetime.now()
            
            logger.info(f"Scout task {task_id} completed")
            
            return {
                "task_id": task_id,
                "status": "completed",
                "report": report.model_dump()
            }
            
        except Exception as e:
            logger.error(f"Scout task {task_id} failed: {e}")
            task.status = TaskStatus.FAILED
            task.error_message = str(e)
            task.updated_at = datetime.now()
            
            raise
    
    async def discover_trends(
        self,
        platform: Platform,
        keywords: List[str]
    ) -> TrendReport:
        """
        发现趋势
        
        Args:
            platform: 目标平台
            keywords: 关键词列表
            
        Returns:
            TrendReport: 趋势报告
        """
        logger.info(f"Discovering trends for {platform.value} with keywords: {keywords}")
        
        # 模拟趋势发现（实际实现应调用平台 API）
        trends = await self._fetch_platform_trends(platform, keywords)
        
        # 使用 AI 分析趋势
        analysis = await self._analyze_trends(trends)
        
        # 生成建议
        recommendations = await self._generate_recommendations(trends, platform)
        
        report = TrendReport(
            request_id=f"trend-{datetime.now().timestamp()}",
            platform=platform,
            trends=trends,
            analysis=analysis,
            recommendations=recommendations
        )
        
        logger.info(f"Trend report generated with {len(trends)} trends")
        
        return report
    
    async def _fetch_platform_trends(
        self,
        platform: Platform,
        keywords: List[str]
    ) -> List[TrendData]:
        """
        获取平台趋势数据
        
        注意：这是模拟实现，实际应调用各平台 API
        """
        # 模拟趋势数据
        mock_trends = [
            TrendData(
                topic=f"#{platform.value}_hot_topic_{i}",
                score=random.uniform(60, 100),
                keywords=keywords or ["热门", " trending"],
                source=platform.value,
                metadata={
                    "views": random.randint(10000, 1000000),
                    "engagement": random.uniform(0.05, 0.25)
                }
            )
            for i in range(1, 6)
        ]
        
        # 按热度排序
        mock_trends.sort(key=lambda x: x.score, reverse=True)
        
        return mock_trends
    
    async def _analyze_trends(self, trends: List[TrendData]) -> str:
        """
        使用 AI 分析趋势
        
        Args:
            trends: 趋势数据列表
            
        Returns:
            str: 分析摘要
        """
        if not self.mcp_client:
            # 如果没有 MCP 客户端，返回简单分析
            return f"发现 {len(trends)} 个热点话题，建议关注前 3 个高热度话题。"
        
        try:
            # 构建分析提示
            trend_summary = "\n".join([
                f"{i+1}. {t.topic} (热度: {t.score:.1f})"
                for i, t in enumerate(trends[:5])
            ])
            
            prompt = f"""分析以下热点话题趋势，给出简要分析：

{trend_summary}

请提供：
1. 整体趋势特点
2. 最值得关注的方向
3. 内容创作建议
"""
            
            analysis = await self.mcp_client.generate_text(prompt)
            return analysis
            
        except Exception as e:
            logger.error(f"AI trend analysis failed: {e}")
            return f"趋势分析暂时不可用，发现 {len(trends)} 个热点话题。"
    
    async def _generate_recommendations(
        self,
        trends: List[TrendData],
        platform: Platform
    ) -> List[str]:
        """
        生成内容建议
        
        Args:
            trends: 趋势数据
            platform: 目标平台
            
        Returns:
            List[str]: 建议列表
        """
        top_trends = trends[:3]
        
        recommendations = [
            f"关注热点话题 '{t.topic}'，预计可获得高曝光",
            f"结合 '{t.keywords[0]}' 关键词创作内容",
            f"针对 {platform.value} 平台特性优化内容形式"
        ]
        
        return recommendations
    
    async def competitor_analysis(
        self,
        competitor_id: str,
        platform: Platform
    ) -> Dict[str, Any]:
        """
        竞品分析
        
        Args:
            competitor_id: 竞品ID
            platform: 平台
            
        Returns:
            Dict[str, Any]: 分析结果
        """
        logger.info(f"Analyzing competitor {competitor_id} on {platform.value}")
        
        # 模拟竞品分析
        return {
            "competitor_id": competitor_id,
            "platform": platform.value,
            "content_count": random.randint(10, 100),
            "avg_engagement": random.uniform(0.03, 0.15),
            "top_topics": ["topic1", "topic2", "topic3"],
            "posting_frequency": "daily",
            "best_performing_content": "video"
        }
    
    def setup_a2a(self):
        """设置 A2A 服务器"""
        if not self.enable_a2a:
            return
        
        agent_card = create_agent_card(
            name=self.name,
            description="热点发现与趋势分析 Agent",
            url=f"http://localhost:{self.port}",
            version="1.0.0",
            skills=[
                AgentSkill(
                    id="discover_trends",
                    name="Discover Trends",
                    description="分析平台趋势并发现热点话题",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "platform": {"type": "string", "enum": ["douyin", "xiaohongshu", "private"]},
                            "keywords": {"type": "array", "items": {"type": "string"}}
                        }
                    },
                    outputSchema={
                        "type": "object",
                        "properties": {
                            "trends": {"type": "array"},
                            "analysis": {"type": "string"},
                            "recommendations": {"type": "array"}
                        }
                    }
                ),
                AgentSkill(
                    id="competitor_analysis",
                    name="Competitor Analysis",
                    description="分析竞品账号的内容策略",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "competitor_id": {"type": "string"},
                            "platform": {"type": "string"}
                        }
                    },
                    outputSchema={
                        "type": "object",
                        "properties": {
                            "content_count": {"type": "integer"},
                            "avg_engagement": {"type": "number"},
                            "top_topics": {"type": "array"}
                        }
                    }
                )
            ]
        )
        
        self.a2a_server = A2AServer(agent_card)
        
        # 将 A2A 路由添加到 FastAPI
        a2a_app = self.a2a_server.get_app()
        self.app.mount("/a2a", a2a_app)
        
        logger.info(f"A2A server set up for {self.name}")
    
    def set_mcp_client(self, client: MCPClient):
        """设置 MCP 客户端"""
        self.mcp_client = client
        logger.info("MCP client set for ScoutAgent")
    
    def run(self):
        """运行 Agent"""
        import uvicorn
        
        self.setup_a2a()
        
        logger.info(f"Starting ScoutAgent on port {self.port}")
        uvicorn.run(self.app, host="0.0.0.0", port=self.port)


# 便捷函数：创建 ScoutAgent 实例
def create_scout_agent(
    name: str = "scout-agent",
    port: int = 8001,
    mcp_client: Optional[MCPClient] = None
) -> ScoutAgent:
    """
    创建 ScoutAgent 实例
    
    Args:
        name: Agent 名称
        port: 服务端口
        mcp_client: MCP 客户端
        
    Returns:
        ScoutAgent: ScoutAgent 实例
    """
    agent = ScoutAgent(name=name, port=port)
    if mcp_client:
        agent.set_mcp_client(mcp_client)
    return agent


if __name__ == "__main__":
    # 配置日志
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    
    # 创建并运行 Agent
    agent = create_scout_agent()
    agent.run()
