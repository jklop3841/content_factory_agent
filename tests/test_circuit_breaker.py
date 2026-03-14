"""
熔断器测试
"""
import asyncio
import pytest
from shared.circuit_breaker import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    CircuitState,
    create_circuit_breaker
)


@pytest.fixture
def circuit_breaker():
    """创建测试用的熔断器"""
    return CircuitBreaker(
        name="test-cb",
        failure_threshold=3,
        recovery_timeout=1,
        half_open_max_calls=2
    )


@pytest.mark.asyncio
async def test_circuit_breaker_initial_state(circuit_breaker):
    """测试熔断器初始状态"""
    assert circuit_breaker.state == CircuitState.CLOSED
    assert circuit_breaker.failure_count == 0


@pytest.mark.asyncio
async def test_circuit_breaker_success(circuit_breaker):
    """测试成功调用"""
    async def success_func():
        return "success"
    
    result = await circuit_breaker.call(success_func)
    assert result == "success"
    assert circuit_breaker.state == CircuitState.CLOSED


@pytest.mark.asyncio
async def test_circuit_breaker_failure(circuit_breaker):
    """测试失败调用"""
    async def fail_func():
        raise ValueError("test error")
    
    # 前几次失败应该保持 CLOSED
    for i in range(2):
        with pytest.raises(ValueError):
            await circuit_breaker.call(fail_func)
        assert circuit_breaker.state == CircuitState.CLOSED
    
    # 第 3 次失败应该触发熔断
    with pytest.raises(ValueError):
        await circuit_breaker.call(fail_func)
    assert circuit_breaker.state == CircuitState.OPEN


@pytest.mark.asyncio
async def test_circuit_breaker_open_rejects_calls(circuit_breaker):
    """测试熔断器打开时拒绝调用"""
    async def fail_func():
        raise ValueError("test error")
    
    # 触发熔断
    for _ in range(3):
        try:
            await circuit_breaker.call(fail_func)
        except ValueError:
            pass
    
    assert circuit_breaker.state == CircuitState.OPEN
    
    # 新的调用应该被拒绝
    async def any_func():
        return "should not reach"
    
    with pytest.raises(CircuitBreakerOpenError):
        await circuit_breaker.call(any_func)


@pytest.mark.asyncio
async def test_circuit_breaker_recovery(circuit_breaker):
    """测试熔断器恢复"""
    async def fail_func():
        raise ValueError("test error")
    
    # 触发熔断
    for _ in range(3):
        try:
            await circuit_breaker.call(fail_func)
        except ValueError:
            pass
    
    assert circuit_breaker.state == CircuitState.OPEN
    
    # 等待恢复超时
    await asyncio.sleep(1.1)
    
    # 再次调用应该进入 HALF_OPEN
    async def success_func():
        return "success"
    
    result = await circuit_breaker.call(success_func)
    assert result == "success"
    assert circuit_breaker.state == CircuitState.CLOSED


@pytest.mark.asyncio
async def test_create_circuit_breaker():
    """测试创建熔断器"""
    cb = create_circuit_breaker(
        name="test-create",
        failure_threshold=5,
        recovery_timeout=30,
        half_open_max_calls=3
    )
    
    assert cb.name == "test-create"
    assert cb.state == CircuitState.CLOSED
