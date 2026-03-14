"""
Temporal Workflows for Content Factory
"""
from .content_factory import (
    ContentProductionWorkflow,
    MetricsCollectionWorkflow,
    ScheduledContentWorkflow,
)
from .activities import (
    scout_discover_trends,
    scout_analyze_competitor,
    creator_generate_content,
    creator_optimize_content,
    distributor_publish_content,
    distributor_collect_metrics,
    notify_completion,
    compensate_scout,
    compensate_creator,
    compensate_distributor,
)
from .worker import run_worker, start_worker_sync, create_temporal_client

__all__ = [
    # Workflows
    "ContentProductionWorkflow",
    "MetricsCollectionWorkflow",
    "ScheduledContentWorkflow",
    # Activities
    "scout_discover_trends",
    "scout_analyze_competitor",
    "creator_generate_content",
    "creator_optimize_content",
    "distributor_publish_content",
    "distributor_collect_metrics",
    "notify_completion",
    "compensate_scout",
    "compensate_creator",
    "compensate_distributor",
    # Worker
    "run_worker",
    "start_worker_sync",
    "create_temporal_client",
]
