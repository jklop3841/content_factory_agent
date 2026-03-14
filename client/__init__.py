"""
Workflow Client for Content Factory
"""
from .workflow_client import ContentFactoryClient, trigger_content_production

__all__ = [
    "ContentFactoryClient",
    "trigger_content_production",
]
