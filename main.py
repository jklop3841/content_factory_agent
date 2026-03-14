"""
Content Factory Agent - Main Entry Point

ID 52 雷达站终极形态 - Multi-Agent 内容生产工厂

Usage:
    # 启动所有组件
    python main.py all
    
    # 启动单个组件
    python main.py scout
    python main.py creator
    python main.py distributor
    python main.py worker
    
    # 触发工作流
    python main.py produce --platform douyin --keywords "AI,科技"
"""
import argparse
import asyncio
import logging
import sys
from typing import List

from shared.config import settings
from shared.models import Platform

# 配置日志
def setup_logging(level: str = "INFO"):
    """设置日志"""
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout)
        ]
    )


def run_scout_agent():
    """运行 Scout Agent"""
    from agents.scout_agent import create_scout_agent
    
    agent = create_scout_agent(
        name="scout-agent",
        port=settings.SCOUT_AGENT_PORT
    )
    agent.run()


def run_creator_agent():
    """运行 Creator Agent"""
    from agents.creator_agent import create_creator_agent
    
    agent = create_creator_agent(
        name="creator-agent",
        port=settings.CREATOR_AGENT_PORT
    )
    agent.run()


def run_distributor_agent():
    """运行 Distributor Agent"""
    from agents.distributor_agent import create_distributor_agent
    
    agent = create_distributor_agent(
        name="distributor-agent",
        port=settings.DISTRIBUTOR_AGENT_PORT
    )
    agent.run()


def run_worker():
    """运行 Temporal Worker"""
    from workflows.worker import start_worker_sync
    
    start_worker_sync()


async def trigger_production(platform: str, keywords: List[str], auto_publish: bool = False):
    """触发内容生产"""
    from client.workflow_client import ContentFactoryClient
    
    client = ContentFactoryClient()
    
    try:
        result = await client.produce_content(
            platform=Platform(platform),
            keywords=keywords,
            auto_publish=auto_publish
        )
        
        print("\n" + "=" * 60)
        print("CONTENT PRODUCTION RESULT")
        print("=" * 60)
        print(f"Request ID: {result.get('request_id')}")
        print(f"Success: {result.get('success')}")
        
        if result.get('trend_report'):
            trends = result['trend_report'].get('trends', [])
            print(f"\nTrends Discovered: {len(trends)}")
            for i, trend in enumerate(trends[:3], 1):
                print(f"  {i}. {trend.get('topic')} (Score: {trend.get('score', 0):.1f})")
        
        if result.get('content_package'):
            contents = result['content_package'].get('contents', [])
            print(f"\nContents Generated: {len(contents)}")
            for i, content in enumerate(contents[:2], 1):
                print(f"  {i}. {content.get('title', 'Untitled')[:50]}...")
        
        if result.get('publish_results'):
            publishes = result['publish_results']
            print(f"\nPublished: {len(publishes)} items")
            for pub in publishes[:2]:
                status = pub.get('status', 'unknown')
                url = pub.get('url', 'N/A')
                print(f"  - Status: {status}, URL: {url}")
        
        if result.get('error'):
            print(f"\nError: {result['error']}")
        
        print("=" * 60)
        
    finally:
        await client.close()


def run_all():
    """运行所有组件（使用多进程）"""
    import multiprocessing
    
    processes = []
    
    # 启动 Scout Agent
    p1 = multiprocessing.Process(target=run_scout_agent)
    p1.start()
    processes.append(p1)
    
    # 启动 Creator Agent
    p2 = multiprocessing.Process(target=run_creator_agent)
    p2.start()
    processes.append(p2)
    
    # 启动 Distributor Agent
    p3 = multiprocessing.Process(target=run_distributor_agent)
    p3.start()
    processes.append(p3)
    
    # 启动 Worker
    p4 = multiprocessing.Process(target=run_worker)
    p4.start()
    processes.append(p4)
    
    print("All components started. Press Ctrl+C to stop.")
    
    try:
        for p in processes:
            p.join()
    except KeyboardInterrupt:
        print("\nStopping all components...")
        for p in processes:
            p.terminate()
            p.join()


def main():
    """主入口"""
    parser = argparse.ArgumentParser(
        description="Content Factory Agent - ID 52 雷达站终极形态",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # 启动所有组件
  python main.py all
  
  # 启动 Scout Agent
  python main.py scout
  
  # 触发内容生产
  python main.py produce --platform douyin --keywords "AI,科技" --auto-publish
        """
    )
    
    parser.add_argument(
        "command",
        choices=["all", "scout", "creator", "distributor", "worker", "produce"],
        help="Command to execute"
    )
    
    # produce 命令的参数
    parser.add_argument(
        "--platform",
        choices=["douyin", "xiaohongshu", "private"],
        default="douyin",
        help="Target platform (default: douyin)"
    )
    
    parser.add_argument(
        "--keywords",
        type=str,
        default="热门, trending",
        help="Comma-separated keywords (default: '热门, trending')"
    )
    
    parser.add_argument(
        "--auto-publish",
        action="store_true",
        help="Auto publish content after generation"
    )
    
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Log level (default: INFO)"
    )
    
    args = parser.parse_args()
    
    # 设置日志
    setup_logging(args.log_level)
    
    # 执行命令
    if args.command == "all":
        run_all()
    elif args.command == "scout":
        run_scout_agent()
    elif args.command == "creator":
        run_creator_agent()
    elif args.command == "distributor":
        run_distributor_agent()
    elif args.command == "worker":
        run_worker()
    elif args.command == "produce":
        keywords = [k.strip() for k in args.keywords.split(",")]
        asyncio.run(trigger_production(args.platform, keywords, args.auto_publish))


if __name__ == "__main__":
    main()
