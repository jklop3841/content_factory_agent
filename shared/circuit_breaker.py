"""
熔断器实现 - ID 52 雷达站终极形态
防止级联故障，实现故障隔离
"""
import asyncio
import logging
from enum import Enum
from datetime import datetime, timedelta
from typing import Callable, Optional, TypeVar, Generic
from functools import wraps

logger = logging.getLogger(__name__)

T = TypeVar('T')


class CircuitState(Enum):
    """熔断器状态"""
    CLOSED = "closed"       # 正常状态
    OPEN = "open"          # 熔断状态
    HALF_OPEN = "half_open"  # 半开状态


class CircuitBreakerError(Exception):
    """熔断器异常"""
    pass


class CircuitBreakerOpenError(CircuitBreakerError):
    """熔断器打开异常"""
    pass


class CircuitBreaker:
    """
    熔断器实现
    
    状态流转:
    CLOSED -> OPEN: 失败次数 >= threshold
    OPEN -> HALF_OPEN: 超过 recovery_timeout
    HALF_OPEN -> CLOSED: 连续成功次数 >= half_open_max_calls
    HALF_OPEN -> OPEN: 任何失败
    """
    
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: int = 30,
        half_open_max_calls: int = 3,
        expected_exception: type = Exception
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max_calls = half_open_max_calls
        self.expected_exception = expected_exception
        
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time: Optional[datetime] = None
        self._half_open_calls = 0
        self._lock = asyncio.Lock()
    
    @property
    def state(self) -> CircuitState:
        """获取当前状态"""
        return self._state
    
    @property
    def failure_count(self) -> int:
        """获取失败次数"""
        return self._failure_count
    
    async def call(self, func: Callable[..., T], *args, **kwargs) -> T:
        """
        调用被保护的函数
        
        Args:
            func: 要调用的函数
            *args, **kwargs: 函数参数
            
        Returns:
            函数返回值
            
        Raises:
            CircuitBreakerOpenError: 熔断器打开时
            Exception: 函数执行异常
        """
        async with self._lock:
            await self._update_state()
            
            if self._state == CircuitState.OPEN:
                logger.warning(f"[{self.name}] Circuit breaker is OPEN, rejecting call")
                raise CircuitBreakerOpenError(
                    f"Circuit breaker '{self.name}' is OPEN"
                )
            
            if self._state == CircuitState.HALF_OPEN:
                if self._half_open_calls >= self.half_open_max_calls:
                    logger.warning(f"[{self.name}] Half-open call limit reached")
                    raise CircuitBreakerOpenError(
                        f"Circuit breaker '{self.name}' half-open limit reached"
                    )
                self._half_open_calls += 1
        
        # 执行函数（在锁外执行）
        try:
            result = await func(*args, **kwargs)
            await self._on_success()
            return result
        except self.expected_exception as e:
            await self._on_failure()
            raise
    
    async def _update_state(self):
        """更新熔断器状态"""
        if self._state == CircuitState.OPEN:
            if self._last_failure_time:
                elapsed = (datetime.now() - self._last_failure_time).total_seconds()
                if elapsed >= self.recovery_timeout:
                    logger.info(f"[{self.name}] Recovery timeout reached, transitioning to HALF_OPEN")
                    self._state = CircuitState.HALF_OPEN
                    self._half_open_calls = 0
                    self._success_count = 0
    
    async def _on_success(self):
        """处理成功调用"""
        async with self._lock:
            if self._state == CircuitState.HALF_OPEN:
                self._success_count += 1
                if self._success_count >= self.half_open_max_calls:
                    logger.info(f"[{self.name}] Success threshold reached, closing circuit")
                    self._reset()
            else:
                # CLOSED 状态下，重置失败计数
                if self._failure_count > 0:
                    self._failure_count = 0
    
    async def _on_failure(self):
        """处理失败调用"""
        async with self._lock:
            self._failure_count += 1
            self._last_failure_time = datetime.now()
            
            if self._state == CircuitState.HALF_OPEN:
                logger.warning(f"[{self.name}] Failure in HALF_OPEN, opening circuit")
                self._state = CircuitState.OPEN
            elif self._failure_count >= self.failure_threshold:
                logger.warning(
                    f"[{self.name}] Failure threshold reached ({self._failure_count}), "
                    f"opening circuit"
                )
                self._state = CircuitState.OPEN
    
    def _reset(self):
        """重置熔断器"""
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time = None
        self._half_open_calls = 0
    
    def get_stats(self) -> dict:
        """获取熔断器统计信息"""
        return {
            "name": self.name,
            "state": self._state.value,
            "failure_count": self._failure_count,
            "success_count": self._success_count,
            "last_failure_time": self._last_failure_time.isoformat() if self._last_failure_time else None,
        }


def circuit_breaker(
    name: Optional[str] = None,
    failure_threshold: int = 5,
    recovery_timeout: int = 30,
    half_open_max_calls: int = 3
):
    """
    熔断器装饰器
    
    Usage:
        @circuit_breaker(name="my_service", failure_threshold=3)
        async def my_async_function():
            pass
    """
    cb = CircuitBreaker(
        name=name or "default",
        failure_threshold=failure_threshold,
        recovery_timeout=recovery_timeout,
        half_open_max_calls=half_open_max_calls
    )
    
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        async def wrapper(*args, **kwargs):
            return await cb.call(func, *args, **kwargs)
        
        # 附加熔断器实例，便于外部访问
        wrapper._circuit_breaker = cb
        return wrapper
    
    return decorator


# 全局熔断器注册表
_circuit_breakers: dict[str, CircuitBreaker] = {}


def get_circuit_breaker(name: str) -> Optional[CircuitBreaker]:
    """获取熔断器实例"""
    return _circuit_breakers.get(name)


def register_circuit_breaker(cb: CircuitBreaker):
    """注册熔断器"""
    _circuit_breakers[cb.name] = cb


def create_circuit_breaker(
    name: str,
    failure_threshold: int = 5,
    recovery_timeout: int = 30,
    half_open_max_calls: int = 3
) -> CircuitBreaker:
    """创建并注册熔断器"""
    cb = CircuitBreaker(
        name=name,
        failure_threshold=failure_threshold,
        recovery_timeout=recovery_timeout,
        half_open_max_calls=half_open_max_calls
    )
    register_circuit_breaker(cb)
    return cb
