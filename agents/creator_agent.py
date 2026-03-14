"""
CreatorAgent - 内容生成 Agent

职责:
- 文案创作
- 标题生成
- 标签推荐
- 视频脚本编写
- 多媒体内容生成

技术特性:
- A2A 协议兼容
- Dapr Pub/Sub 通信
- MCP 调用 AI 服务（豆包/千问）
- 熔断机制保护
"""
import asyncio
import logging
from datetime import datetime
from typing import Dict, Any, List, Optional
import json

from fastapi import FastAPI
from dapr.ext.fastapi import DaprApp
from dapr.clients import DaprClient

import sys
sys.path.append("..")

from shared.models import (
    TrendData, TrendReport, ContentPiece, ContentPackage,
    Platform, AgentTask, TaskStatus
)
from shared.config import settings, PUBSUB_TOPICS
from shared.circuit_breaker import create_circuit_breaker
from a2a import A2AServer, create_agent_card, AgentSkill
from mcp import MCPClient

logger = logging.getLogger(__name__)


class CreatorAgent:
    """
    内容生成 Agent - 文案创作与多媒体生成
    """
    
    def __init__(
        self,
        name: str = "creator-agent",
        port: int = 8002,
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
        
        # MCP 客户端池
        self.mcp_clients: Dict[str, MCPClient] = {}
        self.default_mcp: Optional[str] = None
        
        # 熔断器
        self.circuit_breaker = create_circuit_breaker(
            name="creator-agent",
            failure_threshold=settings.CB_FAILURE_THRESHOLD,
            recovery_timeout=settings.CB_RECOVERY_TIMEOUT,
            half_open_max_calls=settings.CB_HALF_OPEN_MAX_CALLS
        )
        
        # FastAPI 应用
        self.app = FastAPI(title=f"CreatorAgent - {name}")
        self.dapr_app = DaprApp(self.app)
        
        # A2A 服务器
        self.a2a_server: Optional[A2AServer] = None
        
        # 任务存储
        self._tasks: Dict[str, AgentTask] = {}
        
        # 内容模板
        self._content_templates = self._load_templates()
        
        self._setup_routes()
    
    def _setup_routes(self):
        """设置路由和订阅"""
        
        # Dapr Pub/Sub 订阅
        if self.enable_dapr:
            @self.dapr_app.subscribe(
                pubsub=settings.DAPR_PUBSUB_NAME,
                topic=PUBSUB_TOPICS["creator_task"]
            )
            async def handle_creator_task(event):
                """处理内容生成任务"""
                try:
                    data = event.data
                    logger.info(f"Received creator task: {data.get('task_id')}")
                    
                    result = await self.process_task(data)
                    
                    # 发布结果
                    if self.dapr_client:
                        await self.dapr_client.publish_event(
                            pubsub_name=settings.DAPR_PUBSUB_NAME,
                            topic_name=PUBSUB_TOPICS["creator_result"],
                            data=result
                        )
                    
                    return {"status": "success", "result": result}
                    
                except Exception as e:
                    logger.error(f"Failed to process creator task: {e}")
                    return {"status": "error", "message": str(e)}
        
        # HTTP 端点
        @self.app.post("/creator/generate")
        async def generate_content_endpoint(request: dict):
            """生成内容端点"""
            try:
                trend_report = TrendReport(**request.get("trend_report", {}))
                platform = Platform(request.get("platform", "douyin"))
                
                package = await self.circuit_breaker.call(
                    self.generate_content_package,
                    trend_report,
                    platform
                )
                return package.model_dump()
            except Exception as e:
                logger.error(f"Generate content failed: {e}")
                return {"error": str(e)}
        
        @self.app.post("/creator/copywriting")
        async def generate_copywriting_endpoint(request: dict):
            """生成文案端点"""
            try:
                topic = request.get("topic", "")
                platform = Platform(request.get("platform", "douyin"))
                style = request.get("style", "casual")
                
                content = await self.generate_copywriting(topic, platform, style)
                return {"content": content}
            except Exception as e:
                logger.error(f"Generate copywriting failed: {e}")
                return {"error": str(e)}
        
        @self.app.get("/creator/health")
        async def health_check():
            """健康检查"""
            return {
                "status": "healthy",
                "agent": self.name,
                "circuit_state": self.circuit_breaker.state.value,
                "mcp_clients": list(self.mcp_clients.keys()),
                "default_mcp": self.default_mcp
            }
    
    def _load_templates(self) -> Dict[str, Any]:
        """加载内容模板"""
        return {
            "douyin": {
                "title_length": 20,
                "body_length": 100,
                "hashtag_count": 5,
                "style": "short, punchy, engaging"
            },
            "xiaohongshu": {
                "title_length": 30,
                "body_length": 500,
                "hashtag_count": 8,
                "style": "lifestyle, authentic, detailed"
            },
            "private": {
                "title_length": 50,
                "body_length": 1000,
                "hashtag_count": 3,
                "style": "professional, informative"
            }
        }
    
    async def process_task(self, task_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        处理内容生成任务
        
        Args:
            task_data: 任务数据
            
        Returns:
            Dict[str, Any]: 任务结果
        """
        task_id = task_data.get("task_id", f"creator-{datetime.now().timestamp()}")
        
        logger.info(f"Processing creator task {task_id}")
        
        # 更新任务状态
        task = AgentTask(
            task_id=task_id,
            agent_type="creator",
            status=TaskStatus.WORKING,
            input_data=task_data
        )
        self._tasks[task_id] = task
        
        try:
            # 解析输入
            trend_report_data = task_data.get("trend_report", {})
            trend_report = TrendReport(**trend_report_data) if trend_report_data else None
            platform = Platform(task_data.get("platform", "douyin"))
            
            # 生成内容包
            package = await self.generate_content_package(trend_report, platform)
            
            # 更新任务状态
            task.status = TaskStatus.COMPLETED
            task.output_data = package.model_dump()
            task.updated_at = datetime.now()
            
            logger.info(f"Creator task {task_id} completed with {len(package.contents)} contents")
            
            return {
                "task_id": task_id,
                "status": "completed",
                "content_package": package.model_dump()
            }
            
        except Exception as e:
            logger.error(f"Creator task {task_id} failed: {e}")
            task.status = TaskStatus.FAILED
            task.error_message = str(e)
            task.updated_at = datetime.now()
            
            raise
    
    async def generate_content_package(
        self,
        trend_report: Optional[TrendReport],
        platform: Platform,
        count: int = 3
    ) -> ContentPackage:
        """
        生成内容包
        
        Args:
            trend_report: 趋势报告
            platform: 目标平台
            count: 生成内容数量
            
        Returns:
            ContentPackage: 内容包
        """
        logger.info(f"Generating content package for {platform.value}")
        
        contents = []
        trends = trend_report.trends if trend_report else []
        
        for i in range(count):
            # 选择趋势话题
            trend = trends[i] if i < len(trends) else None
            topic = trend.topic if trend else f"热门话题 {i+1}"
            
            # 生成内容
            content = await self._create_content_piece(topic, platform, trend)
            contents.append(content)
        
        package = ContentPackage(
            request_id=f"content-{datetime.now().timestamp()}",
            trend_report_id=trend_report.request_id if trend_report else "",
            contents=contents
        )
        
        return package
    
    async def _create_content_piece(
        self,
        topic: str,
        platform: Platform,
        trend: Optional[TrendData] = None
    ) -> ContentPiece:
        """
        创建单个内容片段
        
        Args:
            topic: 话题
            platform: 平台
            trend: 趋势数据
            
        Returns:
            ContentPiece: 内容片段
        """
        template = self._content_templates.get(platform.value, self._content_templates["douyin"])
        
        # 生成标题
        title = await self._generate_title(topic, platform, template)
        
        # 生成正文
        body = await self._generate_body(topic, platform, template, trend)
        
        # 生成标签
        hashtags = await self._generate_hashtags(topic, platform, template, trend)
        
        # 生成视频脚本（抖音平台）
        video_script = None
        if platform == Platform.DOUYIN:
            video_script = await self._generate_video_script(topic, body)
        
        return ContentPiece(
            title=title,
            body=body,
            hashtags=hashtags,
            video_script=video_script,
            style=template["style"],
            target_platform=platform,
            metadata={
                "trend_score": trend.score if trend else 0,
                "generated_at": datetime.now().isoformat()
            }
        )
    
    async def _generate_title(
        self,
        topic: str,
        platform: Platform,
        template: Dict[str, Any]
    ) -> str:
        """生成标题"""
        max_length = template["title_length"]
        
        prompt = f"""为以下话题生成一个吸引人的标题（{max_length}字以内）：

话题: {topic}
平台: {platform.value}
风格: {template['style']}

要求:
1. 简洁有力，吸引点击
2. 符合平台调性
3. 包含情感或悬念元素

只返回标题文本，不要解释。"""
        
        try:
            title = await self._call_llm(prompt)
            return title.strip()[:max_length]
        except Exception as e:
            logger.error(f"Title generation failed: {e}")
            return f"🔥 {topic}"[:max_length]
    
    async def _generate_body(
        self,
        topic: str,
        platform: Platform,
        template: Dict[str, Any],
        trend: Optional[TrendData] = None
    ) -> str:
        """生成正文"""
        max_length = template["body_length"]
        
        keywords = trend.keywords if trend else [topic]
        keywords_str = ", ".join(keywords[:3])
        
        prompt = f"""为以下话题生成一段内容（{max_length}字以内）：

话题: {topic}
关键词: {keywords_str}
平台: {platform.value}
风格: {template['style']}

要求:
1. 内容有趣、有价值
2. 自然融入关键词
3. 有互动引导（提问或邀请评论）

只返回内容文本。"""
        
        try:
            body = await self._call_llm(prompt)
            return body.strip()[:max_length]
        except Exception as e:
            logger.error(f"Body generation failed: {e}")
            return f"关于{topic}的一些想法..."[:max_length]
    
    async def _generate_hashtags(
        self,
        topic: str,
        platform: Platform,
        template: Dict[str, Any],
        trend: Optional[TrendData] = None
    ) -> List[str]:
        """生成标签"""
        count = template["hashtag_count"]
        
        keywords = trend.keywords if trend else [topic]
        
        prompt = f"""为以下话题生成{count}个热门标签：

话题: {topic}
相关关键词: {', '.join(keywords)}
平台: {platform.value}

要求:
1. 标签要与话题高度相关
2. 包含热门标签和长尾标签
3. 格式: #标签名

只返回标签列表，每行一个。"""
        
        try:
            hashtags_text = await self._call_llm(prompt)
            hashtags = [h.strip() for h in hashtags_text.split("\n") if h.strip().startswith("#")]
            
            # 确保数量
            if len(hashtags) < count:
                hashtags.extend([f"#{topic}", "#热门", "# trending"][:count - len(hashtags)])
            
            return hashtags[:count]
        except Exception as e:
            logger.error(f"Hashtag generation failed: {e}")
            return [f"#{topic}", "#热门", "# trending"][:count]
    
    async def _generate_video_script(
        self,
        topic: str,
        body: str
    ) -> str:
        """生成视频脚本"""
        prompt = f"""为以下话题生成一个短视频脚本（15-30秒）：

话题: {topic}
内容: {body[:100]}...

要求:
1. 分镜描述
2. 口播文案
3. 画面建议
4. 音乐风格建议

格式:
[分镜1] 画面描述
文案: xxx

[分镜2] ..."""
        
        try:
            script = await self._call_llm(prompt)
            return script.strip()
        except Exception as e:
            logger.error(f"Script generation failed: {e}")
            return f"[开场] 展示{topic}相关画面\n文案: {body[:50]}..."
    
    async def generate_copywriting(
        self,
        topic: str,
        platform: Platform,
        style: str = "casual"
    ) -> str:
        """
        生成文案
        
        Args:
            topic: 话题
            platform: 平台
            style: 风格
            
        Returns:
            str: 文案内容
        """
        prompt = f"""为以下话题生成一段{platform.value}平台的文案：

话题: {topic}
风格: {style}

要求:
1. 符合平台调性
2. 有吸引力
3. 适合传播

只返回文案内容。"""
        
        return await self._call_llm(prompt)
    
    async def _call_llm(self, prompt: str) -> str:
        """
        调用 LLM
        
        Args:
            prompt: 提示词
            
        Returns:
            str: LLM 输出
        """
        if not self.mcp_clients or not self.default_mcp:
            # 如果没有 MCP 客户端，返回模拟响应
            logger.warning("No MCP client available, returning mock response")
            return f"[模拟] 基于提示: {prompt[:50]}..."
        
        client = self.mcp_clients.get(self.default_mcp)
        if not client:
            raise RuntimeError(f"MCP client '{self.default_mcp}' not found")
        
        try:
            result = await client.generate_text(prompt)
            return result
        except Exception as e:
            logger.error(f"LLM call failed: {e}")
            raise
    
    def add_mcp_client(self, name: str, client: MCPClient, set_default: bool = False):
        """
        添加 MCP 客户端
        
        Args:
            name: 客户端名称
            client: MCP 客户端
            set_default: 是否设为默认
        """
        self.mcp_clients[name] = client
        if set_default or not self.default_mcp:
            self.default_mcp = name
        logger.info(f"Added MCP client: {name} (default: {set_default})")
    
    def setup_a2a(self):
        """设置 A2A 服务器"""
        if not self.enable_a2a:
            return
        
        agent_card = create_agent_card(
            name=self.name,
            description="内容生成 Agent - 文案创作与多媒体生成",
            url=f"http://localhost:{self.port}",
            version="1.0.0",
            skills=[
                AgentSkill(
                    id="generate_content",
                    name="Generate Content",
                    description="根据趋势报告生成平台优化的内容",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "trend_report": {"type": "object"},
                            "platform": {"type": "string"},
                            "count": {"type": "integer"}
                        }
                    },
                    outputSchema={
                        "type": "object",
                        "properties": {
                            "contents": {"type": "array"},
                            "request_id": {"type": "string"}
                        }
                    }
                ),
                AgentSkill(
                    id="generate_copywriting",
                    name="Generate Copywriting",
                    description="生成营销文案",
                    inputSchema={
                        "type": "object",
                        "properties": {
                            "topic": {"type": "string"},
                            "platform": {"type": "string"},
                            "style": {"type": "string"}
                        }
                    },
                    outputSchema={
                        "type": "object",
                        "properties": {
                            "content": {"type": "string"}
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
        
        logger.info(f"Starting CreatorAgent on port {self.port}")
        uvicorn.run(self.app, host="0.0.0.0", port=self.port)


# 便捷函数：创建 CreatorAgent 实例
def create_creator_agent(
    name: str = "creator-agent",
    port: int = 8002,
    mcp_clients: Optional[Dict[str, MCPClient]] = None,
    default_mcp: Optional[str] = None
) -> CreatorAgent:
    """
    创建 CreatorAgent 实例
    
    Args:
        name: Agent 名称
        port: 服务端口
        mcp_clients: MCP 客户端字典
        default_mcp: 默认 MCP 客户端名称
        
    Returns:
        CreatorAgent: CreatorAgent 实例
    """
    agent = CreatorAgent(name=name, port=port)
    
    if mcp_clients:
        for name, client in mcp_clients.items():
            is_default = (name == default_mcp) or (default_mcp is None and not agent.mcp_clients)
            agent.add_mcp_client(name, client, set_default=is_default)
    
    return agent


if __name__ == "__main__":
    # 配置日志
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    
    # 创建并运行 Agent
    agent = create_creator_agent()
    agent.run()
