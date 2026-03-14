"""
Temporal Worker - 内容工厂工作流执行器

Worker 负责：
1. 连接到 Temporal Server
2. 注册 Workflows 和 Activities
3. 从 Task Queue 拉取任务并执行
4. 处理任务失败和重试

Worker 可以水平扩展：
- 启动多个 Worker 实例处理同一 Task Queue
- Temporal 自动进行负载均衡
"""
import asyncio
import logging
from typing import List, Type

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker

from shared.config import settings

# 导入 Workflows
from .content_factory import (
    ContentProductionWorkflow,
    MetricsCollectionWorkflow,
    ScheduledContentWorkflow,
)

# 导入 Activities
from .activities import (
    # Scout
    scout_discover_trends,
    scout_analyze_competitor,
    # Creator
    creator_generate_content,
    creator_optimize_content,
    # Distributor
    distributor_publish_content,
    distributor_collect_metrics,
    # Utility
    notify_completion,
    compensate_scout,
    compensate_creator,
    compensate_distributor,
)

logger = logging.getLogger(__name__)


# 所有 Workflow 类
WORKFLOWS: List[Type[workflow.Defn]] = [
    ContentProductionWorkflow,
    MetricsCollectionWorkflow,
    ScheduledContentWorkflow,
]

# 所有 Activity 函数
ACTIVITIES = [
    # Scout
    scout_discover_trends,
    scout_analyze_competitor,
    # Creator
    creator_generate_content,
    creator_optimize_content,
    # Distributor
    distributor_publish_content,
    distributor_collect_metrics,
    # Utility
    notify_completion,
    compensate_scout,
    compensate_creator,
    compensate_distributor,
]


async def create_temporal_client() -> Client:
    """
    创建 Temporal 客户端
    
    Returns:
        Client: Temporal 客户端
    """
    client = await Client.connect(
        settings.TEMPORAL_HOST,
        namespace=settings.TEMPORAL_NAMESPACE
    )
    logger.info(f"Connected to Temporal Server: {settings.TEMPORAL_HOST}")
    return client


async def run_worker(
    client: Client = None,
    task_queue: str = None,
    max_concurrent_activities: int = 100,
    max_concurrent_workflows: int = 100
):
    """
    运行 Temporal Worker
    
    Args:
        client: Temporal 客户端（可选，会自动创建）
        task_queue: 任务队列名称
        max_concurrent_activities: 最大并发 Activity 数
        max_concurrent_workflows: 最大并发 Workflow 数
    """
    if client is None:
        client = await create_temporal_client()
    
    task_queue = task_queue or settings.TEMPORAL_TASK_QUEUE
    
    logger.info(f"Starting Worker on task queue: {task_queue}")
    logger.info(f"Max concurrent activities: {max_concurrent_activities}")
    logger.info(f"Max concurrent workflows: {max_concurrent_workflows}")
    
    # 创建 Worker
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=WORKFLOWS,
        activities=ACTIVITIES,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=max_concurrent_workflows,
    )
    
    # 运行 Worker（阻塞）
    await worker.run()


async def run_worker_with_graceful_shutdown(
    task_queue: str = None,
    shutdown_timeout: float = 30.0
):
    """
    运行 Worker 并支持优雅关闭
    
    Args:
        task_queue: 任务队列名称
        shutdown_timeout: 关闭超时时间（秒）
    """
    client = await create_temporal_client()
    task_queue = task_queue or settings.TEMPORAL_TASK_QUEUE
    
    logger.info(f"Starting Worker with graceful shutdown on: {task_queue}")
    
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=WORKFLOWS,
        activities=ACTIVITIES,
    )
    
    # 使用 asyncio.Event 实现优雅关闭
    shutdown_event = asyncio.Event()
    
    async def shutdown_handler():
        """关闭处理函数"""
        logger.info("Shutdown signal received, waiting for tasks to complete...")
        
        # 设置 Worker 为 draining 状态
        worker.shutdown()
        
        # 等待关闭完成
        try:
            await asyncio.wait_for(worker.run(), timeout=shutdown_timeout)
        except asyncio.TimeoutError:
            logger.warning("Shutdown timeout, forcing exit")
        
        shutdown_event.set()
    
    # 注册信号处理
    import signal
    loop = asyncio.get_event_loop()
    
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(shutdown_handler()))
    
    try:
        # 运行 Worker
        await worker.run()
    except asyncio.CancelledError:
        logger.info("Worker cancelled")
    finally:
        # 清理
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(sig)


def start_worker_sync(
    task_queue: str = None,
    max_concurrent_activities: int = 100
):
    """
    同步方式启动 Worker（用于命令行）
    
    Args:
        task_queue: 任务队列名称
        max_concurrent_activities: 最大并发 Activity 数
    """
    asyncio.run(run_worker(
        task_queue=task_queue,
        max_concurrent_activities=max_concurrent_activities
    ))


async def health_check() -> dict:
    """
    Worker 健康检查
    
    Returns:
        dict: 健康状态
    """
    try:
        client = await create_temporal_client()
        
        # 检查 Namespace 是否存在
        # 注意：Temporal Python SDK 可能没有直接的 namespace 检查 API
        # 这里仅作为示例
        
        return {
            "status": "healthy",
            "temporal_host": settings.TEMPORAL_HOST,
            "namespace": settings.TEMPORAL_NAMESPACE,
            "task_queue": settings.TEMPORAL_TASK_QUEUE
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "error": str(e)
        }


if __name__ == "__main__":
    # 配置日志
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    
    # 启动 Worker
    logger.info("=" * 50)
    logger.info("Content Factory Temporal Worker")
    logger.info("=" * 50)
    logger.info(f"Temporal Host: {settings.TEMPORAL_HOST}")
    logger.info(f"Namespace: {settings.TEMPORAL_NAMESPACE}")
    logger.info(f"Task Queue: {settings.TEMPORAL_TASK_QUEUE}")
    logger.info("=" * 50)
    
    try:
        start_worker_sync()
    except KeyboardInterrupt:
        logger.info("Worker stopped by user")
    except Exception as e:
        logger.error(f"Worker failed: {e}")
        raise
