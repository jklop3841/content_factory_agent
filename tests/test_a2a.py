"""
A2A Protocol 测试
"""
import pytest
from a2a.models import (
    AgentCard,
    AgentSkill,
    Task,
    TaskState,
    Message,
    TextPart,
    create_agent_card
)
from a2a.registry import AgentRegistry, get_registry, reset_registry


@pytest.fixture
def sample_agent_card():
    """创建示例 Agent Card"""
    return create_agent_card(
        name="test-agent",
        description="A test agent",
        url="http://localhost:8000",
        version="1.0.0",
        skills=[
            AgentSkill(
                id="test-skill",
                name="Test Skill",
                description="A test skill",
                inputSchema={"type": "object"},
                outputSchema={"type": "object"}
            )
        ]
    )


def test_agent_card_creation(sample_agent_card):
    """测试 Agent Card 创建"""
    assert sample_agent_card.name == "test-agent"
    assert sample_agent_card.version == "1.0.0"
    assert len(sample_agent_card.skills) == 1
    assert sample_agent_card.skills[0].id == "test-skill"


def test_agent_card_serialization(sample_agent_card):
    """测试 Agent Card 序列化"""
    data = sample_agent_card.model_dump()
    
    assert data["name"] == "test-agent"
    assert data["url"] == "http://localhost:8000"
    assert "skills" in data


def test_task_creation():
    """测试 Task 创建"""
    message = Message(
        role="user",
        parts=[TextPart(text="Hello")]
    )
    
    task = Task(
        id="test-task-1",
        status=TaskState.SUBMITTED,
        history=[message]
    )
    
    assert task.id == "test-task-1"
    assert task.status == TaskState.SUBMITTED
    assert len(task.history) == 1


@pytest.mark.asyncio
async def test_agent_registry():
    """测试 Agent 注册表"""
    reset_registry()
    registry = get_registry()
    
    agent_card = create_agent_card(
        name="registry-test-agent",
        description="Test agent for registry",
        url="http://localhost:8001"
    )
    
    # 注册 Agent
    result = await registry.register(agent_card)
    assert result is True
    
    # 获取 Agent
    retrieved = registry.get_agent("registry-test-agent")
    assert retrieved is not None
    assert retrieved.name == "registry-test-agent"
    
    # 列出所有 Agent
    agents = registry.list_agents()
    assert "registry-test-agent" in agents
    
    # 注销 Agent
    unregistered = registry.unregister("registry-test-agent")
    assert unregistered is True
    
    # 确认已注销
    assert registry.get_agent("registry-test-agent") is None


@pytest.mark.asyncio
async def test_agent_registry_query():
    """测试 Agent 注册表查询"""
    reset_registry()
    registry = get_registry()
    
    # 注册多个 Agent
    agent1 = create_agent_card(
        name="search-agent",
        description="Search agent",
        url="http://localhost:8001",
        skills=[
            AgentSkill(id="search", name="Search", description="Search skill")
        ]
    )
    
    agent2 = create_agent_card(
        name="analysis-agent",
        description="Analysis agent",
        url="http://localhost:8002",
        skills=[
            AgentSkill(id="analyze", name="Analyze", description="Analyze skill")
        ]
    )
    
    await registry.register(agent1)
    await registry.register(agent2)
    
    # 按能力查询
    from a2a.models import AgentQuery
    
    query = AgentQuery(capability="search")
    results = registry.query_agents(query)
    
    assert len(results) == 1
    assert results[0].name == "search-agent"
    
    # 按技能ID查询
    skill_results = registry.find_agents_by_skill("analyze")
    assert len(skill_results) == 1
    assert skill_results[0].name == "analysis-agent"
