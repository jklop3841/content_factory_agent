"""
Workflow Client - 内容工厂工作流客户端

用于触发和管理工作流执行
"""
import asyncio
import logging
from datetime import datetime, timedelta
from typing import Optional, Dict, Any
from uuid import uuid4

from temporalio.client import Client
from temporalio.common import RetryPolicy, ScheduleAction, ScheduleSpec, ScheduleIntervalSpec

import sys
sys.path.append("..")

from shared.config import settings
from shared.models import WorkflowInput, Platform
from workflows.content_factory import ContentProductionWorkflow, MetricsCollectionWorkflow

logger = logging.getLogger(__name__)


class ContentFactoryClient:
    """
    内容工厂客户端
    
    用于：
    - 触发工作流
    - 查询工作流状态
    - 取消工作流
    - 创建定时调度
    """
    
    def __init__(self, client: Optional[Client] = None):
        self.client = client
        self._connected = False
    
    async def connect(self):
        """连接到 Temporal Server"""
        if not self.client:
            self.client = await Client.connect(
                settings.TEMPORAL_HOST,
                namespace=settings.TEMPORAL_NAMESPACE
            )
            self._connected = True
            logger.info(f"Connected to Temporal: {settings.TEMPORAL_HOST}")
    
    async def close(self):
        """关闭连接"""
        if self.client and self._connected:
            # Temporal Python SDK 的 Client 没有显式的 close 方法
            self.client = None
            self._connected = False
            logger.info("Disconnected from Temporal")
    
    async def produce_content(
        self,
        platform: Platform = Platform.DOUYIN,
        keywords: list = None,
        content_style: str = "casual",
        auto_publish: bool = True,
        schedule_time: Optional[datetime] = None,
        request_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        触发内容生产工作流
        
        Args:
            platform: 目标平台
            keywords: 关键词列表
            content_style: 内容风格
            auto_publish: 是否自动发布
            schedule_time: 定时发布时间
            request_id: 自定义请求ID
            
        Returns:
            Dict: 工作流执行结果
        """
        await self.connect()
        
        request_id = request_id or f"content-{datetime.now().strftime('%Y%m%d%H%M%S')}-{str(uuid4())[:8]}"
        
        input_data = {
            "request_id": request_id,
            "platform": platform.value,
            "keywords": keywords or ["热门", " trending"],
            "content_style": content_style,
            "auto_publish": auto_publish,
            "schedule_time": schedule_time.isoformat() if schedule_time else None
        }
        
        logger.info(f"Starting content production workflow: {request_id}")
        
        try:
            # 启动工作流
            handle = await self.client.start_workflow(
                ContentProductionWorkflow.run,
                input_data,
                id=request_id,
                task_queue=settings.TEMPORAL_TASK_QUEUE,
                retry_policy=RetryPolicy(
                    maximum_attempts=1  # 工作流级别不重试
                )
            )
            
            logger.info(f"Workflow started: {handle.id}")
            
            # 等待工作流完成
            result = await handle.result()
            
            logger.info(f"Workflow completed: {handle.id}, success={result.get('success')}")
            
            return result
            
        except Exception as e:
            logger.error(f"Workflow failed: {e}")
            return {
                "request_id": request_id,
                "success": False,
                "error": str(e)
            }
    
    async def produce_content_async(
        self,
        platform: Platform = Platform.DOUYIN,
        keywords: list = None,
        content_style: str = "casual",
        auto_publish: bool = True,
        schedule_time: Optional[datetime] = None,
        request_id: Optional[str] = None
    ) -> str:
        """
        异步触发内容生产工作流（不等待结果）
        
        Args:
            platform: 目标平台
            keywords: 关键词列表
            content_style: 内容风格
            auto_publish: 是否自动发布
            schedule_time: 定时发布时间
            request_id: 自定义请求ID
            
        Returns:
            str: 工作流ID
        """
        await self.connect()
        
        request_id = request_id or f"content-{datetime.now().strftime('%Y%m%d%H%M%S')}-{str(uuid4())[:8]}"
        
        input_data = {
            "request_id": request_id,
            "platform": platform.value,
            "keywords": keywords or ["热门", " trending"],
            "content_style": content_style,
            "auto_publish": auto_publish,
            "schedule_time": schedule_time.isoformat() if schedule_time else None
        }
        
        # 启动工作流
        handle = await self.client.start_workflow(
            ContentProductionWorkflow.run,
            input_data,
            id=request_id,
            task_queue=settings.TEMPORAL_TASK_QUEUE
        )
        
        logger.info(f"Workflow started (async): {handle.id}")
        
        return handle.id
    
    async def get_workflow_status(self, workflow_id: str) -> Dict[str, Any]:
        """
        获取工作流状态
        
        Args:
            workflow_id: 工作流ID
            
        Returns:
            Dict: 工作流状态
        """
        await self.connect()
        
        try:
            handle = self.client.get_workflow_handle(workflow_id)
            
            # 获取工作流描述
            description = await handle.describe()
            
            return {
                "workflow_id": workflow_id,
                "status": description.status.name if description.status else "unknown",
                "run_id": description.run_id,
                "start_time": description.start_time.isoformat() if description.start_time else None,
                "close_time": description.close_time.isoformat() if description.close_time else None,
            }
            
        except Exception as e:
            logger.error(f"Failed to get workflow status: {e}")
            return {
                "workflow_id": workflow_id,
                "error": str(e)
            }
    
    async def cancel_workflow(self, workflow_id: str) -> bool:
        """
        取消工作流
        
        Args:
            workflow_id: 工作流ID
            
        Returns:
            bool: 是否成功取消
        """
        await self.connect()
        
        try:
            handle = self.client.get_workflow_handle(workflow_id)
            await handle.cancel()
            
            logger.info(f"Workflow cancelled: {workflow_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to cancel workflow: {e}")
            return False
    
    async def create_schedule(
        self,
        schedule_id: str,
        cron_expression: str,
        platform: Platform = Platform.DOUYIN,
        keywords: list = None,
        content_style: str = "casual"
    ) -> bool:
        """
        创建定时调度
        
        Args:
            schedule_id: 调度ID
            cron_expression: Cron 表达式
            platform: 目标平台
            keywords: 关键词列表
            content_style: 内容风格
            
        Returns:
            bool: 是否创建成功
        """
        await self.connect()
        
        input_data = {
            "request_id": f"scheduled-{schedule_id}",
            "platform": platform.value,
            "keywords": keywords or ["热门"],
            "content_style": content_style,
            "auto_publish": True
        }
        
        try:
            # 创建调度
            await self.client.create_schedule(
                schedule_id,
                ScheduleAction(
                    workflow=ContentProductionWorkflow.run,
                    args=(input_data,),
                    id=f"scheduled-{schedule_id}-{{{{.ScheduleTime}}}}",
                    task_queue=settings.TEMPORAL_TASK_QUEUE
                ),
                spec=ScheduleSpec(
                    cron_expressions=[cron_expression]
                )
            )
            
            logger.info(f"Schedule created: {schedule_id} with cron: {cron_expression}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to create schedule: {e}")
            return False
    
    async def delete_schedule(self, schedule_id: str) -> bool:
        """
        删除定时调度
        
        Args:
            schedule_id: 调度ID
            
        Returns:
            bool: 是否删除成功
        """
        await self.connect()
        
        try:
            handle = self.client.get_schedule_handle(schedule_id)
            await handle.delete()
            
            logger.info(f"Schedule deleted: {schedule_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to delete schedule: {e}")
            return False
    
    async def collect_metrics(
        self,
        publish_ids: list,
        platform: Platform = Platform.DOUYIN
    ) -> Dict[str, Any]:
        """
        触发数据采集工作流
        
        Args:
            publish_ids: 发布ID列表
            platform: 平台
            
        Returns:
            Dict: 采集结果
        """
        await self.connect()
        
        request_id = f"metrics-{datetime.now().strftime('%Y%m%d%H%M%S')}"
        
        input_data = {
            "request_id": request_id,
            "publish_ids": publish_ids,
            "platform": platform.value,
            "collection_interval": 24
        }
        
        logger.info(f"Starting metrics collection: {request_id}")
        
        try:
            handle = await self.client.start_workflow(
                MetricsCollectionWorkflow.run,
                input_data,
                id=request_id,
                task_queue=settings.TEMPORAL_TASK_QUEUE
            )
            
            result = await handle.result()
            
            logger.info(f"Metrics collection completed: {request_id}")
            
            return result
            
        except Exception as e:
            logger.error(f"Metrics collection failed: {e}")
            return {
                "request_id": request_id,
                "error": str(e)
            }


# 便捷函数
async def trigger_content_production(
    platform: str = "douyin",
    keywords: list = None
) -> Dict[str, Any]:
    """
    便捷函数：触发内容生产
    
    Args:
        platform: 平台名称
        keywords: 关键词列表
        
    Returns:
        Dict: 工作流结果
    """
    client = ContentFactoryClient()
    
    try:
        result = await client.produce_content(
            platform=Platform(platform),
            keywords=keywords or ["热门", " trending"]
        )
        return result
    finally:
        await client.close()


async def main():
    """
    示例：使用客户端触发工作流
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    
    client = ContentFactoryClient()
    
    try:
        # 触发内容生产
        result = await client.produce_content(
            platform=Platform.DOUYIN,
            keywords=["AI", "科技", "创新"],
            content_style="professional",
            auto_publish=False  # 测试时不自动发布
        )
        
        print("=" * 50)
        print("Workflow Result:")
        print("=" * 50)
        print(f"Success: {result.get('success')}")
        print(f"Request ID: {result.get('request_id')}")
        
        if result.get('trend_report'):
            print(f"Trends found: {len(result['trend_report'].get('trends', []))}")
        
        if result.get('content_package'):
            print(f"Contents generated: {len(result['content_package'].get('contents', []))}")
        
        if result.get('error'):
            print(f"Error: {result['error']}")
        
        print("=" * 50)
        
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
