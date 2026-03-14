"""
Temporal Workflows - 内容工厂主工作流

Workflow 是确定性代码，负责编排 Activity 的执行顺序。
Workflow 代码必须是确定性的：
- 不能执行 I/O 操作
- 不能调用非确定性函数（如 random, time.now()）
- 使用 workflow.now() 获取当前时间
- 使用 workflow.random() 生成随机数

Temporal 保证 Workflow 的 Durable Execution：
- 崩溃后自动恢复
- 任务永不丢失
- 可重放执行历史
"""
import logging
from datetime import timedelta
from typing import Dict, Any, List

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError

# 导入 Activity（必须在 workflow 模块中导入）
with workflow.unsafe.imports_passed_through():
    from .activities import (
        scout_discover_trends,
        creator_generate_content,
        distributor_publish_content,
        distributor_collect_metrics,
        notify_completion,
        compensate_scout,
        compensate_creator,
        compensate_distributor,
    )

logger = logging.getLogger(__name__)


# ============================================================================
# Workflow 定义
# ============================================================================

@workflow.defn
class ContentProductionWorkflow:
    """
    内容生产工作流
    
    编排 Scout -> Creator -> Distributor 的完整流程
    
    流程:
    1. ScoutAgent 发现趋势
    2. CreatorAgent 生成内容
    3. DistributorAgent 发布内容
    4. (可选) 采集互动数据
    
    容错:
    - 每个 Activity 有独立的重试策略
    - 失败时执行 Saga 补偿
    - 支持取消操作
    """
    
    def __init__(self):
        self._request_id: str = ""
        self._is_cancelled: bool = False
    
    @workflow.run
    async def run(self, input_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        执行内容生产工作流
        
        Args:
            input_data: 工作流输入参数
                - request_id: 请求ID
                - platform: 目标平台
                - keywords: 关键词列表
                - content_style: 内容风格
                - auto_publish: 是否自动发布
                - schedule_time: 定时发布时间
                
        Returns:
            Dict: 工作流执行结果
        """
        self._request_id = input_data.get("request_id", "unknown")
        
        logger.info(f"Workflow started: {self._request_id}")
        
        # 工作流结果
        result = {
            "request_id": self._request_id,
            "success": False,
            "trend_report": None,
            "content_package": None,
            "publish_results": [],
            "error": None
        }
        
        # 记录已执行的步骤，用于补偿
        executed_steps = []
        
        try:
            # =====================================================================
            # Step 1: Scout - 发现趋势
            # =====================================================================
            logger.info(f"[{self._request_id}] Step 1: Scout - Discovering trends")
            
            scout_input = {
                "request_id": self._request_id,
                "platform": input_data.get("platform", "douyin"),
                "keywords": input_data.get("keywords", [])
            }
            
            trend_report = await workflow.execute_activity(
                scout_discover_trends,
                scout_input,
                start_to_close_timeout=timedelta(minutes=5),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(minutes=1),
                    maximum_attempts=3,
                    non_retryable_error_types=["ApplicationError"]
                )
            )
            
            result["trend_report"] = trend_report
            executed_steps.append("scout")
            
            logger.info(f"[{self._request_id}] Scout completed successfully")
            
            # =====================================================================
            # Step 2: Creator - 生成内容
            # =====================================================================
            logger.info(f"[{self._request_id}] Step 2: Creator - Generating content")
            
            creator_input = {
                "request_id": self._request_id,
                "trend_report": trend_report,
                "platform": input_data.get("platform", "douyin"),
                "content_style": input_data.get("content_style", "casual")
            }
            
            content_package = await workflow.execute_activity(
                creator_generate_content,
                creator_input,
                start_to_close_timeout=timedelta(minutes=10),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=2),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(minutes=2),
                    maximum_attempts=3,
                    non_retryable_error_types=["ApplicationError"]
                )
            )
            
            result["content_package"] = content_package
            executed_steps.append("creator")
            
            logger.info(f"[{self._request_id}] Creator completed successfully")
            
            # =====================================================================
            # Step 3: Distributor - 发布内容
            # =====================================================================
            if input_data.get("auto_publish", True):
                logger.info(f"[{self._request_id}] Step 3: Distributor - Publishing content")
                
                # 获取内容列表
                contents = content_package.get("contents", [])
                publish_results = []
                
                for idx, content in enumerate(contents):
                    distributor_input = {
                        "request_id": f"{self._request_id}-{idx}",
                        "content": content,
                        "config": {
                            "platform": input_data.get("platform", "douyin"),
                            "schedule_time": input_data.get("schedule_time"),
                            "auto_publish": True
                        }
                    }
                    
                    try:
                        publish_result = await workflow.execute_activity(
                            distributor_publish_content,
                            distributor_input,
                            start_to_close_timeout=timedelta(minutes=5),
                            retry_policy=RetryPolicy(
                                initial_interval=timedelta(seconds=1),
                                backoff_coefficient=2.0,
                                maximum_interval=timedelta(minutes=1),
                                maximum_attempts=5,  # 发布可能因平台限制失败，重试更多次
                                non_retryable_error_types=["ApplicationError"]
                            )
                        )
                        
                        publish_results.append(publish_result)
                        logger.info(f"[{self._request_id}] Content {idx} published: {publish_result.get('url')}")
                        
                    except ActivityError as e:
                        logger.error(f"[{self._request_id}] Failed to publish content {idx}: {e}")
                        # 单个内容发布失败不影响其他内容
                        publish_results.append({
                            "status": "failed",
                            "error": str(e),
                            "content_index": idx
                        })
                
                result["publish_results"] = publish_results
                executed_steps.append("distributor")
                
                logger.info(f"[{self._request_id}] Distributor completed: {len(publish_results)} contents")
            
            # =====================================================================
            # 成功完成
            # =====================================================================
            result["success"] = True
            
            # 发送完成通知
            await workflow.execute_activity(
                notify_completion,
                {"request_id": self._request_id, "success": True, "result": result},
                start_to_close_timeout=timedelta(minutes=1)
            )
            
            logger.info(f"[{self._request_id}] Workflow completed successfully")
            
        except CancelledError:
            logger.warning(f"[{self._request_id}] Workflow cancelled")
            self._is_cancelled = True
            result["error"] = "Workflow cancelled"
            
            # 执行补偿
            await self._compensate(executed_steps, input_data)
            
            raise
            
        except Exception as e:
            logger.error(f"[{self._request_id}] Workflow failed: {e}")
            result["error"] = str(e)
            
            # 执行补偿
            await self._compensate(executed_steps, input_data)
            
            # 发送失败通知
            await workflow.execute_activity(
                notify_completion,
                {"request_id": self._request_id, "success": False, "error": str(e)},
                start_to_close_timeout=timedelta(minutes=1)
            )
        
        return result
    
    async def _compensate(self, executed_steps: List[str], input_data: Dict[str, Any]):
        """
        执行 Saga 补偿
        
        按照执行顺序的逆序执行补偿操作
        
        Args:
            executed_steps: 已执行的步骤列表
            input_data: 原始输入数据
        """
        logger.info(f"[{self._request_id}] Executing compensation for steps: {executed_steps}")
        
        # 逆序执行补偿
        for step in reversed(executed_steps):
            try:
                if step == "scout":
                    await workflow.execute_activity(
                        compensate_scout,
                        {"request_id": self._request_id, "input": input_data},
                        start_to_close_timeout=timedelta(minutes=1)
                    )
                    
                elif step == "creator":
                    await workflow.execute_activity(
                        compensate_creator,
                        {"request_id": self._request_id, "input": input_data},
                        start_to_close_timeout=timedelta(minutes=1)
                    )
                    
                elif step == "distributor":
                    await workflow.execute_activity(
                        compensate_distributor,
                        {"request_id": self._request_id, "input": input_data},
                        start_to_close_timeout=timedelta(minutes=1)
                    )
                
                logger.info(f"[{self._request_id}] Compensation for {step} completed")
                
            except Exception as e:
                logger.error(f"[{self._request_id}] Compensation for {step} failed: {e}")
                # 补偿失败继续执行其他补偿
    
    @workflow.signal
    async def cancel(self):
        """取消工作流信号"""
        logger.info(f"[{self._request_id}] Cancel signal received")
        self._is_cancelled = True


@workflow.defn
class MetricsCollectionWorkflow:
    """
    数据采集工作流
    
    定期采集已发布内容的互动数据
    """
    
    @workflow.run
    async def run(self, input_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        执行数据采集
        
        Args:
            input_data:
                - publish_ids: 发布ID列表
                - platform: 平台
                - collection_interval: 采集间隔（小时）
                
        Returns:
            Dict: 采集结果
        """
        request_id = input_data.get("request_id", "unknown")
        publish_ids = input_data.get("publish_ids", [])
        platform = input_data.get("platform", "douyin")
        collection_interval = input_data.get("collection_interval", 24)  # 默认24小时
        
        logger.info(f"[{request_id}] Metrics collection started for {len(publish_ids)} posts")
        
        results = []
        
        for publish_id in publish_ids:
            try:
                metrics = await workflow.execute_activity(
                    distributor_collect_metrics,
                    {"publish_id": publish_id, "platform": platform},
                    start_to_close_timeout=timedelta(minutes=2)
                )
                
                results.append({
                    "publish_id": publish_id,
                    "metrics": metrics,
                    "status": "success"
                })
                
            except Exception as e:
                logger.error(f"[{request_id}] Failed to collect metrics for {publish_id}: {e}")
                results.append({
                    "publish_id": publish_id,
                    "error": str(e),
                    "status": "failed"
                })
        
        logger.info(f"[{request_id}] Metrics collection completed: {len(results)} results")
        
        return {
            "request_id": request_id,
            "results": results,
            "collected_at": workflow.now().isoformat()
        }


@workflow.defn
class ScheduledContentWorkflow:
    """
    定时内容工作流
    
    按计划定期执行内容生产
    """
    
    @workflow.run
    async def run(self, input_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        执行定时内容生产
        
        Args:
            input_data:
                - schedule: 调度配置（cron表达式或间隔）
                - content_config: 内容生产配置
                
        Returns:
            Dict: 执行结果
        """
        request_id = input_data.get("request_id", "unknown")
        
        logger.info(f"[{request_id}] Scheduled content workflow started")
        
        # 执行内容生产工作流
        content_workflow = ContentProductionWorkflow()
        
        result = await workflow.execute_child_workflow(
            ContentProductionWorkflow.run,
            input_data.get("content_config", {}),
            id=f"{request_id}-child",
            task_queue="content-factory-queue"
        )
        
        logger.info(f"[{request_id}] Scheduled content workflow completed")
        
        return {
            "request_id": request_id,
            "child_result": result,
            "executed_at": workflow.now().isoformat()
        }
