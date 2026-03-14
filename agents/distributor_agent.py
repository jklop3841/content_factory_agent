"""
DistributorAgent - 分发 Agent

职责:
- 多平台内容发布
- 定时调度
- 发布状态追踪
- 数据回采

支持平台:
- 抖音 (Douyin)
- 小红书 (Xiaohongshu)
- 私域 (Private)

技术特性:
- A2A 协议兼容
- Dapr Pub/Sub 通信
- 熔断机制保护
- 重试与补偿
"""
import asyncio
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
import random

from fastapi import FastAPI
from dapr.ext.fastapi import DaprApp
from dapr.clients import DaprClient

import sys
sys.path.append("..")

from shared.models import (
    ContentPiece, ContentPackage, PublishResult, PublishConfig,
    Platform, AgentTask, TaskStatus
)
from shared.config import settings, PUBSUB_TOPICS
from shared.circuit_breaker import create_circuit_breaker
from a2a import A2AServer, create_agent_card, AgentSkill

logger = logging.getLogger(__name__)


class DistributorAgent:
    """
    分发 Agent - 多平台内容发布
    """
    
    def __init__(
        self,
        name: str = "distributor-agent",
        port: int = 8003,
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
        
        # 熔断器（按平台）
        self.circuit_breakers: Dict[str, Any] = {}
        for platform in Platform:
            self.circuit_breakers[platform.value] = create_circuit_breaker(
                name=f"distributor-{platform.value}",
                failure_threshold=settings.CB_FAILURE_THRESHOLD,
                recovery_timeout=settings.CB_RECOVERY_TIMEOUT,
                half_open_max_calls=settings.CB_HALF_OPEN_MAX_CALLS
            )
        
        # FastAPI 应用
        self.app = FastAPI(title=f"DistributorAgent - {name}")
        self.dapr_app = DaprApp(self.app)
        
        # A2A 服务器
        self.a2a_server: Optional[A2AServer] = None
        
        # 任务存储
        self._tasks: Dict[str, AgentTask] = {}
        self._publish_results: Dict[str, PublishResult] = {}
        
        # 平台 API 配置（模拟）
        self._platform_apis = self._init_platform_apis()
        
        self._setup_routes()
    
    def _setup_routes(self):
        """设置路由和订阅"""
        
        # Dapr Pub/Sub 订阅
        if self.enable_dapr:
            @self.dapr_app.subscribe(
                pubsub=settings.DAPR_PUBSUB_NAME,
                topic=PUBSUB_TOPICS["distributor_task"]
            )
            async def handle_distributor_task(event):
                """处理分发任务"""
                try:
                    data = event.data
                    logger.info(f"Received distributor task: {data.get('task_id')}")
                    
                    result = await self.process_task(data)
                    
                    # 发布结果
                    if self.dapr_client:
                        await self.dapr_client.publish_event(
                            pubsub_name=settings.DAPR_PUBSUB_NAME,
                            topic_name=PUBSUB_TOPICS["distributor_result"],
                            data=result
                        )
                    
                    return {"status": "success", "result": result}
                    
                except Exception as e:
                    logger.error(f"Failed to process distributor task: {e}")
                    return {"status": "error", "message": str(e)}
        
        # HTTP 端点
        @self.app.post("/distributor/publish")
        async def publish_endpoint(request: dict):
            """发布内容端点"""
            try:
                content = ContentPiece(**request.get("content", {}))
                config = PublishConfig(**request.get("config", {}))
                
                cb = self.circuit_breakers.get(config.platform.value)
                if not cb:
                    return {"error": f"Unknown platform: {config.platform.value}"}
                
                result = await cb.call(self.publish_content, content, config)
                return result.model_dump()
            except Exception as e:
                logger.error(f"Publish failed: {e}")
                return {"error": str(e)}
        
        @self.app.post("/distributor/publish-batch")
        async def publish_batch_endpoint(request: dict):
            """批量发布端点"""
            try:
                package = ContentPackage(**request.get("package", {}))
                configs = [PublishConfig(**c) for c in request.get("configs", [])]
                
                results = await self.publish_batch(package, configs)
                return {"results": [r.model_dump() for r in results]}
            except Exception as e:
                logger.error(f"Batch publish failed: {e}")
                return {"error": str(e)}
        
        @self.app.get("/distributor/status/{publish_id}")
        async def get_publish_status(publish_id: str):
            """获取发布状态"""
            result = self._publish_results.get(publish_id)
            if not result:
                return {"error": "Publish result not found"}
            return result.model_dump()
        
        @self.app.get("/distributor/health")
        async def health_check():
            """健康检查"""
            cb_states = {
                name: cb.state.value
                for name, cb in self.circuit_breakers.items()
            }
            return {
                "status": "healthy",
                "agent": self.name,
                "circuit_states": cb_states,
                "pending_tasks": len(self._tasks)
            }
    
    def _init_platform_apis(self) -> Dict[str, Any]:
        """初始化平台 API 配置"""
        return {
            "douyin": {
                "base_url": "https://open.douyin.com",
                "publish_endpoint": "/video/upload",
                "rate_limit": 100,  # 每小时限制
                "retry_policy": {"max_retries": 3, "backoff": 2}
            },
            "xiaohongshu": {
                "base_url": "https://open.xiaohongshu.com",
                "publish_endpoint": "/notes/create",
                "rate_limit": 50,
                "retry_policy": {"max_retries": 3, "backoff": 2}
            },
            "private": {
                "base_url": "https://api.private.com",
                "publish_endpoint": "/content/publish",
                "rate_limit": 200,
                "retry_policy": {"max_retries": 5, "backoff": 1}
            }
        }
    
    async def process_task(self, task_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        处理分发任务
        
        Args:
            task_data: 任务数据
            
        Returns:
            Dict[str, Any]: 任务结果
        """
        task_id = task_data.get("task_id", f"distributor-{datetime.now().timestamp()}")
        
        logger.info(f"Processing distributor task {task_id}")
        
        # 更新任务状态
        task = AgentTask(
            task_id=task_id,
            agent_type="distributor",
            status=TaskStatus.WORKING,
            input_data=task_data
        )
        self._tasks[task_id] = task
        
        try:
            # 解析输入
            content_data = task_data.get("content", {})
            content = ContentPiece(**content_data) if content_data else None
            
            if not content:
                raise ValueError("Content is required")
            
            config_data = task_data.get("config", {})
            config = PublishConfig(**config_data) if config_data else PublishConfig(
                platform=content.target_platform
            )
            
            # 发布内容
            result = await self.publish_content(content, config)
            
            # 更新任务状态
            task.status = TaskStatus.COMPLETED if result.status == TaskStatus.COMPLETED else TaskStatus.FAILED
            task.output_data = result.model_dump()
            task.updated_at = datetime.now()
            
            logger.info(f"Distributor task {task_id} completed: {result.status}")
            
            return {
                "task_id": task_id,
                "status": result.status.value,
                "publish_result": result.model_dump()
            }
            
        except Exception as e:
            logger.error(f"Distributor task {task_id} failed: {e}")
            task.status = TaskStatus.FAILED
            task.error_message = str(e)
            task.updated_at = datetime.now()
            
            raise
    
    async def publish_content(
        self,
        content: ContentPiece,
        config: PublishConfig
    ) -> PublishResult:
        """
        发布内容到指定平台
        
        Args:
            content: 内容片段
            config: 发布配置
            
        Returns:
            PublishResult: 发布结果
        """
        platform = config.platform
        publish_id = f"pub-{datetime.now().timestamp()}"
        
        logger.info(f"Publishing content {publish_id} to {platform.value}")
        
        # 检查平台 API 配置
        api_config = self._platform_apis.get(platform.value)
        if not api_config:
            return PublishResult(
                request_id=publish_id,
                content_id=content.metadata.get("id", ""),
                platform=platform,
                status=TaskStatus.FAILED,
                error_message=f"Platform {platform.value} not supported"
            )
        
        try:
            # 模拟发布过程（实际应调用平台 API）
            result = await self._call_platform_api(content, config, api_config)
            
            # 存储结果
            self._publish_results[publish_id] = result
            
            logger.info(f"Content published: {result.url}")
            
            return result
            
        except Exception as e:
            logger.error(f"Publish failed: {e}")
            
            result = PublishResult(
                request_id=publish_id,
                content_id=content.metadata.get("id", ""),
                platform=platform,
                status=TaskStatus.FAILED,
                error_message=str(e)
            )
            self._publish_results[publish_id] = result
            
            return result
    
    async def _call_platform_api(
        self,
        content: ContentPiece,
        config: PublishConfig,
        api_config: Dict[str, Any]
    ) -> PublishResult:
        """
        调用平台 API
        
        注意：这是模拟实现，实际应调用各平台 Open API
        """
        platform = config.platform
        publish_id = f"pub-{datetime.now().timestamp()}"
        
        # 模拟 API 调用延迟
        await asyncio.sleep(random.uniform(0.5, 2.0))
        
        # 模拟随机失败（用于测试熔断器）
        if random.random() < 0.1:  # 10% 失败率
            raise Exception(f"Platform API error: {platform.value} service unavailable")
        
        # 生成模拟结果
        platform_urls = {
            "douyin": f"https://www.douyin.com/video/{random.randint(1000000000, 9999999999)}",
            "xiaohongshu": f"https://www.xiaohongshu.com/explore/{random.randint(1000000000, 9999999999)}",
            "private": f"https://private.com/content/{random.randint(1000000000, 9999999999)}"
        }
        
        post_id = f"{platform.value}_{random.randint(100000, 999999)}"
        
        return PublishResult(
            request_id=publish_id,
            content_id=content.metadata.get("id", ""),
            platform=platform,
            post_id=post_id,
            url=platform_urls.get(platform.value, ""),
            status=TaskStatus.COMPLETED,
            published_at=datetime.now(),
            metrics={
                "views": 0,
                "likes": 0,
                "comments": 0,
                "shares": 0
            }
        )
    
    async def publish_batch(
        self,
        package: ContentPackage,
        configs: List[PublishConfig]
    ) -> List[PublishResult]:
        """
        批量发布内容
        
        Args:
            package: 内容包
            configs: 发布配置列表
            
        Returns:
            List[PublishResult]: 发布结果列表
        """
        logger.info(f"Batch publishing {len(package.contents)} contents to {len(configs)} platforms")
        
        tasks = []
        for content in package.contents:
            for config in configs:
                # 为每个内容-平台组合创建发布任务
                task = self.publish_content(content, config)
                tasks.append(task)
        
        # 并发执行所有发布任务
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # 处理结果
        publish_results = []
        for result in results:
            if isinstance(result, Exception):
                logger.error(f"Publish task failed: {result}")
                # 创建失败结果
                publish_results.append(PublishResult(
                    request_id=f"pub-{datetime.now().timestamp()}",
                    content_id="",
                    platform=Platform.DOUYIN,
                    status=TaskStatus.FAILED,
                    error_message=str(result)
                ))
            else:
                publish_results.append(result)
        
        return publish_results
    
    async def schedule_publish(
        self,
        content: ContentPiece,
        config: PublishConfig,
        schedule_time: datetime
    ) -> str:
        """
        定时发布
        
        Args:
            content: 内容
            config: 发布配置
            schedule_time: 发布时间
            
        Returns:
            str: 调度任务ID
        """
        schedule_id = f"sched-{datetime.now().timestamp()}"
        
        # 计算延迟
        now = datetime.now()
        delay = (schedule_time - now).total_seconds()
        
        if delay <= 0:
            # 立即发布
            result = await self.publish_content(content, config)
            return result.request_id
        
        logger.info(f"Scheduling publish {schedule_id} at {schedule_time}")
        
        # 模拟调度（实际应使用 Temporal Schedule 或类似机制）
        # 这里仅创建任务记录
        task = AgentTask(
            task_id=schedule_id,
            agent_type="distributor",
            status=TaskStatus.PENDING,
            input_data={
                "content": content.model_dump(),
                "config": config.model_dump(),
                "schedule_time": schedule_time.isoformat()
            }
        )
        self._tasks[schedule_id] = task
        
        return schedule_id
    
    async def collect_metrics(
        self,
        publish_id: str,
        platform: Platform
    ) -> Dict[str, Any]:
        """
        采集发布内容的互动数据
        
        Args:
            publish_id: 发布ID
            platform: 平台
            
        Returns:
            Dict[str, Any]: 互动数据
        """
        result = self._publish_results.get(publish_id)
        if not result or not result.post_id:
            return {"error": "Publish result not found or not completed"}
        
        logger.info(f"Collecting metrics for {publish_id} on {platform.value}")
        
        # 模拟数据回采
        metrics = {
            "post_id": result.post_id,
            "platform": platform.value,
            "collected_at": datetime.now().isoformat(),
            "views": random.randint(100, 10000),
            "likes": random.randint(10, 1000),
            "comments": random.randint(0, 100),
            "shares": random.randint(0, 50),
            "saves": random.randint(0, 200)
        }
        
        # 更新结果
        result.metrics = metrics
        self._publish_results[publish_id] = result
        
        return metrics
    
    def setup_a2a(self):
        """设置 A2A 服务器"""
        if not self.enable_a2a:
            return
        
        agent_card = create_agent_card(
            name=self.name,
            description="多平台内容分发 Agent - 支持抖音/小红书/私域",
            url=f"http://localhost:{self.port}",
            version="1.0.0",
            skills=[
                AgentSkill(
                    id="publish_content",
                    name="Publish Content",
                    description="发布内容到指定平台",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "content": {"type": "object"},
                            "config": {
                                "type": "object",
                                "properties": {
                                    "platform": {"type": "string"},
                                    "schedule_time": {"type": "string"},
                                    "auto_publish": {"type": "boolean"}
                                }
                            }
                        }
                    },
                    outputSchema={
                        "type": "object",
                        "properties": {
                            "post_id": {"type": "string"},
                            "url": {"type": "string"},
                            "status": {"type": "string"}
                        }
                    }
                ),
                AgentSkill(
                    id="schedule_publish",
                    name="Schedule Publish",
                    description="定时发布内容",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "content": {"type": "object"},
                            "config": {"type": "object"},
                            "schedule_time": {"type": "string"}
                        }
                    },
                    outputSchema={
                        "type": "object",
                        "properties": {
                            "schedule_id": {"type": "string"}
                        }
                    }
                ),
                AgentSkill(
                    id="collect_metrics",
                    name="Collect Metrics",
                    description="采集发布内容的互动数据",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "publish_id": {"type": "string"},
                            "platform": {"type": "string"}
                        }
                    },
                    outputSchema={
                        "type": "object",
                        "properties": {
                            "views": {"type": "integer"},
                            "likes": {"type": "integer"},
                            "comments": {"type": "integer"}
                        }
                    }
                )
            ]
        )
        
        self.a2a_server = A2AServer(agent_card)
        a2a_app = self.a2a_server.get_app()
        self.app.mount("/a2a", a2a_app)
        
        logger.info(f"A2A server set up for {self.name}")
    
    def run(self):
        """运行 Agent"""
        import uvicorn
        
        self.setup_a2a()
        
        logger.info(f"Starting DistributorAgent on port {self.port}")
        uvicorn.run(self.app, host="0.0.0.0", port=self.port)


# 便捷函数：创建 DistributorAgent 实例
def create_distributor_agent(
    name: str = "distributor-agent",
    port: int = 8003
) -> DistributorAgent:
    """
    创建 DistributorAgent 实例
    
    Args:
        name: Agent 名称
        port: 服务端口
        
    Returns:
        DistributorAgent: DistributorAgent 实例
    """
    return DistributorAgent(name=name, port=port)


if __name__ == "__main__":
    # 配置日志
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    
    # 创建并运行 Agent
    agent = create_distributor_agent()
    agent.run()
