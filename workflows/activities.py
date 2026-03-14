"""
Temporal Activities - 内容工厂工作流活动

Activity 是工作流中的非确定性操作单元，可以：
- 执行 I/O 操作
- 调用外部服务
- 失败并重试
- 超时

注意：Activity 必须幂等，因为可能被重试多次
"""
import asyncio
import logging
from datetime import timedelta
from typing import Dict, Any, List, Optional

from temporalio import activity

import sys
sys.path.append("..")

from shared.models import (
    WorkflowInput, WorkflowResult, TrendReport, ContentPackage,
    PublishResult, Platform, TaskStatus
)
from shared.config import settings
from a2a import A2AClient, Message, TextPart

logger = logging.getLogger(__name__)


# ============================================================================
# Scout Activities
# ============================================================================

@activity.defn
async def scout_discover_trends(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: 发现趋势
    
    调用 ScoutAgent 执行趋势发现任务
    
    Args:
        input_data: 包含 platform, keywords 等参数
        
    Returns:
        Dict: TrendReport 数据
    """
    activity_info = activity.info()
    logger.info(f"Activity {activity_info.activity_id}: Discovering trends")
    
    platform = input_data.get("platform", "douyin")
    keywords = input_data.get("keywords", [])
    
    # 创建 A2A 客户端
    scout_url = f"http://localhost:{settings.SCOUT_AGENT_PORT}"
    client = A2AClient()
    
    try:
        # 发送任务到 ScoutAgent
        message = Message(
            role="user",
            parts=[TextPart(text=f"Discover trends for {platform} with keywords: {keywords}")]
        )
        
        task = await client.send_task(
            agent_url=scout_url,
            message=message
        )
        
        # 等待任务完成（轮询）
        max_retries = 30
        for i in range(max_retries):
            task = await client.get_task(scout_url, task.id)
            
            if task.status == "completed":
                logger.info(f"Trend discovery completed: {task.id}")
                # 从任务产出物中提取结果
                if task.artifacts:
                    return task.artifacts[0].parts[0].data if task.artifacts[0].parts else {}
                return {"status": "completed", "task_id": task.id}
            
            elif task.status == "failed":
                raise activity.ApplicationError(f"Trend discovery failed: {task.id}")
            
            await asyncio.sleep(1)
        
        raise activity.ApplicationError("Trend discovery timeout")
        
    except Exception as e:
        logger.error(f"Scout activity failed: {e}")
        raise activity.ApplicationError(f"Scout activity failed: {e}")
    finally:
        await client.close()


@activity.defn
async def scout_analyze_competitor(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: 竞品分析
    
    Args:
        input_data: 包含 competitor_id, platform 等参数
        
    Returns:
        Dict: 竞品分析结果
    """
    logger.info(f"Analyzing competitor: {input_data.get('competitor_id')}")
    
    # 模拟竞品分析
    await asyncio.sleep(1)
    
    return {
        "competitor_id": input_data.get("competitor_id"),
        "analysis": "Competitor analysis completed",
        "top_topics": ["topic1", "topic2", "topic3"]
    }


# ============================================================================
# Creator Activities
# ============================================================================

@activity.defn
async def creator_generate_content(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: 生成内容
    
    调用 CreatorAgent 生成内容
    
    Args:
        input_data: 包含 trend_report, platform 等参数
        
    Returns:
        Dict: ContentPackage 数据
    """
    activity_info = activity.info()
    logger.info(f"Activity {activity_info.activity_id}: Generating content")
    
    trend_report = input_data.get("trend_report", {})
    platform = input_data.get("platform", "douyin")
    
    # 创建 A2A 客户端
    creator_url = f"http://localhost:{settings.CREATOR_AGENT_PORT}"
    client = A2AClient()
    
    try:
        # 发送任务到 CreatorAgent
        message = Message(
            role="user",
            parts=[TextPart(text=f"Generate content for {platform} based on trend report")]
        )
        
        task = await client.send_task(
            agent_url=creator_url,
            message=message
        )
        
        # 等待任务完成
        max_retries = 60  # 内容生成可能需要更长时间
        for i in range(max_retries):
            task = await client.get_task(creator_url, task.id)
            
            if task.status == "completed":
                logger.info(f"Content generation completed: {task.id}")
                if task.artifacts:
                    return task.artifacts[0].parts[0].data if task.artifacts[0].parts else {}
                return {"status": "completed", "task_id": task.id}
            
            elif task.status == "failed":
                raise activity.ApplicationError(f"Content generation failed: {task.id}")
            
            await asyncio.sleep(1)
        
        raise activity.ApplicationError("Content generation timeout")
        
    except Exception as e:
        logger.error(f"Creator activity failed: {e}")
        raise activity.ApplicationError(f"Creator activity failed: {e}")
    finally:
        await client.close()


@activity.defn
async def creator_optimize_content(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: 优化内容
    
    Args:
        input_data: 包含 content, target_platform 等参数
        
    Returns:
        Dict: 优化后的内容
    """
    logger.info(f"Optimizing content for platform: {input_data.get('target_platform')}")
    
    # 模拟内容优化
    await asyncio.sleep(0.5)
    
    return {
        "optimized": True,
        "improvements": ["improved_title", "better_hashtags"]
    }


# ============================================================================
# Distributor Activities
# ============================================================================

@activity.defn
async def distributor_publish_content(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: 发布内容
    
    调用 DistributorAgent 发布内容
    
    Args:
        input_data: 包含 content, config 等参数
        
    Returns:
        Dict: PublishResult 数据
    """
    activity_info = activity.info()
    logger.info(f"Activity {activity_info.activity_id}: Publishing content")
    
    content = input_data.get("content", {})
    config = input_data.get("config", {})
    platform = config.get("platform", "douyin")
    
    # 创建 A2A 客户端
    distributor_url = f"http://localhost:{settings.DISTRIBUTOR_AGENT_PORT}"
    client = A2AClient()
    
    try:
        # 发送任务到 DistributorAgent
        message = Message(
            role="user",
            parts=[TextPart(text=f"Publish content to {platform}")]
        )
        
        task = await client.send_task(
            agent_url=distributor_url,
            message=message
        )
        
        # 等待任务完成
        max_retries = 30
        for i in range(max_retries):
            task = await client.get_task(distributor_url, task.id)
            
            if task.status == "completed":
                logger.info(f"Content published: {task.id}")
                if task.artifacts:
                    return task.artifacts[0].parts[0].data if task.artifacts[0].parts else {}
                return {"status": "completed", "task_id": task.id}
            
            elif task.status == "failed":
                raise activity.ApplicationError(f"Publish failed: {task.id}")
            
            await asyncio.sleep(1)
        
        raise activity.ApplicationError("Publish timeout")
        
    except Exception as e:
        logger.error(f"Distributor activity failed: {e}")
        raise activity.ApplicationError(f"Distributor activity failed: {e}")
    finally:
        await client.close()


@activity.defn
async def distributor_collect_metrics(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: 采集数据
    
    Args:
        input_data: 包含 publish_id, platform 等参数
        
    Returns:
        Dict: 互动数据
    """
    publish_id = input_data.get("publish_id")
    platform = input_data.get("platform", "douyin")
    
    logger.info(f"Collecting metrics for {publish_id} on {platform}")
    
    # 模拟数据回采
    await asyncio.sleep(1)
    
    return {
        "publish_id": publish_id,
        "platform": platform,
        "views": 1000,
        "likes": 100,
        "comments": 20,
        "shares": 10
    }


# ============================================================================
# Utility Activities
# ============================================================================

@activity.defn
async def notify_completion(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: 通知完成
    
    Args:
        input_data: 包含 workflow_result 等参数
        
    Returns:
        Dict: 通知结果
    """
    request_id = input_data.get("request_id")
    success = input_data.get("success", False)
    
    logger.info(f"Notifying completion for {request_id}: success={success}")
    
    # 模拟通知
    await asyncio.sleep(0.5)
    
    return {
        "notified": True,
        "request_id": request_id,
        "timestamp": "2024-01-01T00:00:00Z"
    }


@activity.defn
async def compensate_scout(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: Scout 补偿操作
    
    当工作流失败时执行补偿
    
    Args:
        input_data: 任务数据
        
    Returns:
        Dict: 补偿结果
    """
    logger.info(f"Compensating scout operation: {input_data.get('task_id')}")
    
    # 执行补偿逻辑
    await asyncio.sleep(0.5)
    
    return {"compensated": True, "operation": "scout"}


@activity.defn
async def compensate_creator(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: Creator 补偿操作
    
    Args:
        input_data: 任务数据
        
    Returns:
        Dict: 补偿结果
    """
    logger.info(f"Compensating creator operation: {input_data.get('task_id')}")
    
    await asyncio.sleep(0.5)
    
    return {"compensated": True, "operation": "creator"}


@activity.defn
async def compensate_distributor(input_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Activity: Distributor 补偿操作
    
    Args:
        input_data: 任务数据
        
    Returns:
        Dict: 补偿结果
    """
    logger.info(f"Compensating distributor operation: {input_data.get('task_id')}")
    
    await asyncio.sleep(0.5)
    
    return {"compensated": True, "operation": "distributor"}
