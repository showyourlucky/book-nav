"""
同步错误处理器
实现超时、重试和降级机制
"""
import time
import logging
import threading
import platform
from datetime import datetime, timedelta
from typing import Callable, Any, Dict, Optional, List
from contextlib import contextmanager
from functools import wraps

# Windows系统没有SIGALRM，需要使用替代方案
IS_WINDOWS = platform.system() == 'Windows'
if not IS_WINDOWS:
    import signal

logger = logging.getLogger(__name__)


class TimeoutError(Exception):
    """超时异常"""
    pass


class SyncRetryError(Exception):
    """重试失败异常"""
    pass


class SyncErrorHandler:
    """同步错误处理器"""
    
    def __init__(self, max_retries: int = 3, retry_delay: int = 5, 
                 timeout: int = 300, failure_mode: str = 'graceful'):
        """
        初始化错误处理器
        
        Args:
            max_retries: 最大重试次数
            retry_delay: 重试延迟（秒）
            timeout: 超时时间（秒）
            failure_mode: 失败模式 (graceful|strict|ignore)
        """
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.timeout = timeout
        self.failure_mode = failure_mode
        self.retry_history = []
        self.error_stats = {
            'total_attempts': 0,
            'successful_attempts': 0,
            'failed_attempts': 0,
            'timeout_errors': 0,
            'retry_errors': 0
        }
    
    @contextmanager
    def timeout_context(self, timeout_seconds: Optional[int] = None):
        """
        超时上下文管理器
        
        Args:
            timeout_seconds: 超时时间，如果为None则使用默认值
        """
        timeout = timeout_seconds or self.timeout
        
        if IS_WINDOWS:
            # Windows系统暂时跳过超时机制
            logger.debug(f"Windows系统跳过超时控制 (配置: {timeout}秒)")
            yield
        else:
            # Unix系统使用信号
            def timeout_handler(signum, frame):
                raise TimeoutError(f"操作超时 ({timeout}秒)")
            
            # 设置信号处理器
            old_handler = signal.signal(signal.SIGALRM, timeout_handler)
            signal.alarm(timeout)
            
            try:
                yield
            except TimeoutError:
                self.error_stats['timeout_errors'] += 1
                logger.error(f"操作超时: {timeout}秒")
                raise
            finally:
                # 恢复原始信号处理器
                signal.alarm(0)
                signal.signal(signal.SIGALRM, old_handler)
    
    def with_retry(self, operation_name: str = "Unknown Operation"):
        """
        重试装饰器
        
        Args:
            operation_name: 操作名称，用于日志记录
        """
        def decorator(func: Callable) -> Callable:
            @wraps(func)
            def wrapper(*args, **kwargs) -> Any:
                return self.execute_with_retry(func, operation_name, *args, **kwargs)
            return wrapper
        return decorator
    
    def execute_with_retry(self, func: Callable, operation_name: str, 
                          *args, **kwargs) -> Any:
        """
        执行函数并在失败时重试
        
        Args:
            func: 要执行的函数
            operation_name: 操作名称
            *args, **kwargs: 函数参数
            
        Returns:
            函数执行结果
            
        Raises:
            SyncRetryError: 重试耗尽后抛出
        """
        self.error_stats['total_attempts'] += 1
        
        last_exception = None
        retry_log = {
            'operation': operation_name,
            'start_time': datetime.utcnow(),
            'attempts': [],
            'success': False
        }
        
        for attempt in range(self.max_retries + 1):  # +1 因为第一次不算重试
            attempt_start = time.time()
            
            try:
                logger.info(f"执行 {operation_name} (第{attempt + 1}次尝试)")
                
                # 使用超时上下文执行函数
                with self.timeout_context():
                    result = func(*args, **kwargs)
                
                # 成功执行
                attempt_info = {
                    'attempt_number': attempt + 1,
                    'success': True,
                    'duration': time.time() - attempt_start,
                    'error': None
                }
                retry_log['attempts'].append(attempt_info)
                retry_log['success'] = True
                retry_log['end_time'] = datetime.utcnow()
                
                self.retry_history.append(retry_log)
                self.error_stats['successful_attempts'] += 1
                
                if attempt > 0:
                    logger.info(f"{operation_name} 在第{attempt + 1}次尝试后成功")
                
                return result
                
            except Exception as e:
                last_exception = e
                attempt_info = {
                    'attempt_number': attempt + 1,
                    'success': False,
                    'duration': time.time() - attempt_start,
                    'error': str(e),
                    'error_type': type(e).__name__
                }
                retry_log['attempts'].append(attempt_info)
                
                logger.warning(f"{operation_name} 第{attempt + 1}次尝试失败: {str(e)}")
                
                # 如果还有重试机会且不是最后一次尝试
                if attempt < self.max_retries:
                    logger.info(f"等待 {self.retry_delay} 秒后重试...")
                    time.sleep(self.retry_delay)
                else:
                    # 重试耗尽
                    retry_log['end_time'] = datetime.utcnow()
                    self.retry_history.append(retry_log)
                    self.error_stats['failed_attempts'] += 1
                    self.error_stats['retry_errors'] += 1
                    
                    error_msg = f"{operation_name} 在 {self.max_retries + 1} 次尝试后失败: {str(last_exception)}"
                    logger.error(error_msg)
                    
                    # 根据失败模式决定行为
                    if self.failure_mode == 'strict':
                        raise SyncRetryError(error_msg) from last_exception
                    elif self.failure_mode == 'graceful':
                        logger.warning(f"graceful模式: 忽略 {operation_name} 失败")
                        return None
                    elif self.failure_mode == 'ignore':
                        logger.info(f"ignore模式: 完全忽略 {operation_name} 失败")
                        return None
        
        # 不应该到达这里
        raise SyncRetryError(f"未预期的错误路径: {operation_name}")
    
    def execute_with_timeout(self, func: Callable, operation_name: str,
                           timeout_seconds: Optional[int] = None,
                           *args, **kwargs) -> Any:
        """
        执行函数并设置超时
        
        Args:
            func: 要执行的函数
            operation_name: 操作名称
            timeout_seconds: 超时时间
            *args, **kwargs: 函数参数
            
        Returns:
            函数执行结果
        """
        try:
            with self.timeout_context(timeout_seconds):
                return func(*args, **kwargs)
        except TimeoutError as e:
            logger.error(f"{operation_name} 超时: {str(e)}")
            if self.failure_mode == 'strict':
                raise
            return None
    
    def create_resilient_executor(self, operation_name: str) -> 'ResilientExecutor':
        """
        创建弹性执行器
        
        Args:
            operation_name: 操作名称
            
        Returns:
            ResilientExecutor实例
        """
        return ResilientExecutor(self, operation_name)
    
    def get_error_statistics(self) -> Dict[str, Any]:
        """获取错误统计信息"""
        stats = self.error_stats.copy()
        
        if stats['total_attempts'] > 0:
            stats['success_rate'] = stats['successful_attempts'] / stats['total_attempts']
            stats['failure_rate'] = stats['failed_attempts'] / stats['total_attempts']
        else:
            stats['success_rate'] = 0.0
            stats['failure_rate'] = 0.0
        
        stats['recent_failures'] = [
            entry for entry in self.retry_history[-10:]  # 最近10次
            if not entry.get('success', False)
        ]
        
        return stats
    
    def get_retry_history(self, limit: int = 20) -> List[Dict]:
        """
        获取重试历史
        
        Args:
            limit: 返回记录数量限制
            
        Returns:
            重试历史列表
        """
        return self.retry_history[-limit:] if limit else self.retry_history
    
    def clear_history(self):
        """清空历史记录"""
        self.retry_history.clear()
        self.error_stats = {
            'total_attempts': 0,
            'successful_attempts': 0,
            'failed_attempts': 0,
            'timeout_errors': 0,
            'retry_errors': 0
        }


class ResilientExecutor:
    """弹性执行器 - 组合超时和重试功能"""
    
    def __init__(self, error_handler: SyncErrorHandler, operation_name: str):
        self.error_handler = error_handler
        self.operation_name = operation_name
    
    def execute(self, func: Callable, *args, **kwargs) -> Any:
        """执行函数，带重试和超时"""
        return self.error_handler.execute_with_retry(
            func, self.operation_name, *args, **kwargs
        )
    
    def execute_timeout_only(self, func: Callable, timeout: Optional[int] = None,
                           *args, **kwargs) -> Any:
        """只执行超时，不重试"""
        return self.error_handler.execute_with_timeout(
            func, self.operation_name, timeout, *args, **kwargs
        )


class CircuitBreaker:
    """断路器模式实现"""
    
    def __init__(self, failure_threshold: int = 5, recovery_timeout: int = 60):
        """
        初始化断路器
        
        Args:
            failure_threshold: 失败阈值
            recovery_timeout: 恢复超时时间（秒）
        """
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failure_count = 0
        self.last_failure_time = None
        self.state = 'CLOSED'  # CLOSED, OPEN, HALF_OPEN
        self.lock = threading.Lock()
    
    def __call__(self, func: Callable) -> Callable:
        """断路器装饰器"""
        @wraps(func)
        def wrapper(*args, **kwargs):
            return self.call(func, *args, **kwargs)
        return wrapper
    
    def call(self, func: Callable, *args, **kwargs) -> Any:
        """
        通过断路器调用函数
        
        Args:
            func: 要调用的函数
            *args, **kwargs: 函数参数
            
        Returns:
            函数执行结果
            
        Raises:
            Exception: 断路器开路时抛出异常
        """
        with self.lock:
            if self.state == 'OPEN':
                # 检查是否可以尝试恢复
                if (self.last_failure_time and 
                    time.time() - self.last_failure_time > self.recovery_timeout):
                    self.state = 'HALF_OPEN'
                    logger.info("断路器进入半开状态，尝试恢复")
                else:
                    raise Exception("断路器开路，拒绝执行操作")
            
            try:
                result = func(*args, **kwargs)
                
                # 成功执行
                if self.state == 'HALF_OPEN':
                    self.state = 'CLOSED'
                    self.failure_count = 0
                    logger.info("断路器恢复正常，回到关闭状态")
                
                return result
                
            except Exception as e:
                self.failure_count += 1
                self.last_failure_time = time.time()
                
                if self.failure_count >= self.failure_threshold:
                    self.state = 'OPEN'
                    logger.error(f"断路器开路，失败次数: {self.failure_count}")
                elif self.state == 'HALF_OPEN':
                    self.state = 'OPEN'
                    logger.error("半开状态下失败，断路器重新开路")
                
                raise
    
    def get_state(self) -> Dict[str, Any]:
        """获取断路器状态"""
        return {
            'state': self.state,
            'failure_count': self.failure_count,
            'failure_threshold': self.failure_threshold,
            'last_failure_time': self.last_failure_time,
            'recovery_timeout': self.recovery_timeout
        }
    
    def reset(self):
        """重置断路器"""
        with self.lock:
            self.state = 'CLOSED'
            self.failure_count = 0
            self.last_failure_time = None
            logger.info("断路器已重置")


def create_sync_error_handler(config: Dict[str, Any]) -> SyncErrorHandler:
    """
    根据配置创建同步错误处理器
    
    Args:
        config: 配置字典
        
    Returns:
        SyncErrorHandler实例
    """
    return SyncErrorHandler(
        max_retries=config.get('SYNC_RETRY_ATTEMPTS', 3),
        retry_delay=config.get('SYNC_RETRY_DELAY', 5),
        timeout=config.get('STARTUP_SYNC_TIMEOUT', 300),
        failure_mode=config.get('SYNC_FAILURE_MODE', 'graceful')
    )