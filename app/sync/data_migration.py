"""
数据迁移工具
用于为现有记录初始化updated_at时间戳
"""
import logging
from datetime import datetime
from typing import Optional, List, Dict, Any
from sqlalchemy import text
from sqlalchemy.orm import Session
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)


class DataMigrationManager:
    """数据迁移管理器"""
    
    def __init__(self, engine: Engine):
        """
        初始化数据迁移管理器
        
        Args:
            engine: 数据库引擎
        """
        self.engine = engine
    
    def initialize_updated_at_timestamps(self) -> Dict[str, Any]:
        """
        为所有现有记录初始化updated_at时间戳
        
        Returns:
            Dict: 迁移结果统计
        """
        result = {
            'success': True,
            'tables_processed': 0,
            'records_updated': 0,
            'errors': [],
            'details': {}
        }
        
        # 需要处理的表和对应的时间戳字段映射
        table_timestamp_mapping = {
            'user': 'created_at',
            'category': 'created_at', 
            'website': 'created_at',
            'tag': 'created_at',
            'invitation_code': 'created_at',
            'background': 'created_at',
            'operation_log': 'created_at',
            'deadlink_check': 'checked_at',
            # site_settings 已经有 updated_at 字段，跳过
        }
        
        with self.engine.connect() as conn:
            for table_name, source_timestamp_field in table_timestamp_mapping.items():
                try:
                    # 更新每个表的updated_at字段
                    updated_count = self._update_table_timestamps(
                        conn, table_name, source_timestamp_field
                    )
                    
                    result['tables_processed'] += 1
                    result['records_updated'] += updated_count
                    result['details'][table_name] = {
                        'updated_count': updated_count,
                        'source_field': source_timestamp_field
                    }
                    
                    logger.info(f"表 {table_name} 更新了 {updated_count} 条记录的 updated_at 字段")
                    
                except Exception as e:
                    error_msg = f"更新表 {table_name} 失败: {str(e)}"
                    result['errors'].append(error_msg)
                    result['success'] = False
                    logger.error(error_msg)
        
        return result
    
    def _update_table_timestamps(self, conn, table_name: str, 
                                source_field: str) -> int:
        """
        更新单个表的时间戳
        
        Args:
            conn: 数据库连接
            table_name: 表名
            source_field: 源时间戳字段名
            
        Returns:
            int: 更新的记录数量
        """
        # 检查表是否存在updated_at字段
        if not self._table_has_updated_at(conn, table_name):
            logger.warning(f"表 {table_name} 没有 updated_at 字段，跳过")
            return 0
        
        # 检查源字段是否存在
        if not self._table_has_field(conn, table_name, source_field):
            logger.warning(f"表 {table_name} 没有 {source_field} 字段，使用当前时间")
            source_field = None
        
        try:
            if source_field:
                # 使用源字段的值更新updated_at
                sql = f"""
                    UPDATE {table_name} 
                    SET updated_at = {source_field} 
                    WHERE updated_at IS NULL
                """
            else:
                # 使用当前时间更新updated_at
                current_time = datetime.utcnow().isoformat()
                sql = f"""
                    UPDATE {table_name} 
                    SET updated_at = '{current_time}'
                    WHERE updated_at IS NULL
                """
            
            with conn.begin():
                result = conn.execute(text(sql))
                return result.rowcount
                
        except Exception as e:
            logger.error(f"执行更新SQL失败: {sql}, 错误: {str(e)}")
            raise
    
    def _table_has_updated_at(self, conn, table_name: str) -> bool:
        """检查表是否有updated_at字段"""
        try:
            # SQLite特定的检查方式
            result = conn.execute(text(f"PRAGMA table_info({table_name})"))
            columns = [row[1] for row in result.fetchall()]  # row[1] 是列名
            return 'updated_at' in columns
        except Exception as e:
            logger.error(f"检查表结构失败: {table_name}, 错误: {str(e)}")
            return False
    
    def _table_has_field(self, conn, table_name: str, field_name: str) -> bool:
        """检查表是否有指定字段"""
        try:
            # SQLite特定的检查方式
            result = conn.execute(text(f"PRAGMA table_info({table_name})"))
            columns = [row[1] for row in result.fetchall()]  # row[1] 是列名
            return field_name in columns
        except Exception as e:
            logger.error(f"检查表字段失败: {table_name}.{field_name}, 错误: {str(e)}")
            return False
    
    def verify_updated_at_initialization(self) -> Dict[str, Any]:
        """
        验证updated_at字段初始化情况
        
        Returns:
            Dict: 验证结果
        """
        result = {
            'verification_passed': True,
            'tables_checked': 0,
            'total_records': 0,
            'records_with_updated_at': 0,
            'records_without_updated_at': 0,
            'table_details': {},
            'issues': []
        }
        
        tables_to_check = [
            'user', 'category', 'website', 'tag', 'invitation_code',
            'background', 'operation_log', 'deadlink_check', 'site_settings'
        ]
        
        with self.engine.connect() as conn:
            for table_name in tables_to_check:
                try:
                    # 检查表是否存在updated_at字段
                    if not self._table_has_updated_at(conn, table_name):
                        issue = f"表 {table_name} 缺少 updated_at 字段"
                        result['issues'].append(issue)
                        result['verification_passed'] = False
                        continue
                    
                    # 统计记录数量
                    total_result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                    total_count = total_result.scalar()
                    
                    # 统计有updated_at的记录数量
                    with_updated_at_result = conn.execute(
                        text(f"SELECT COUNT(*) FROM {table_name} WHERE updated_at IS NOT NULL")
                    )
                    with_updated_at_count = with_updated_at_result.scalar()
                    
                    without_updated_at_count = total_count - with_updated_at_count
                    
                    result['tables_checked'] += 1
                    result['total_records'] += total_count
                    result['records_with_updated_at'] += with_updated_at_count
                    result['records_without_updated_at'] += without_updated_at_count
                    
                    result['table_details'][table_name] = {
                        'total_records': total_count,
                        'with_updated_at': with_updated_at_count,
                        'without_updated_at': without_updated_at_count,
                        'coverage_percentage': (with_updated_at_count / total_count * 100) if total_count > 0 else 100
                    }
                    
                    # 如果有记录缺少updated_at，标记为问题
                    if without_updated_at_count > 0:
                        issue = f"表 {table_name} 有 {without_updated_at_count} 条记录缺少 updated_at"
                        result['issues'].append(issue)
                        result['verification_passed'] = False
                    
                    logger.info(f"表 {table_name}: 总记录 {total_count}, 有时间戳 {with_updated_at_count}")
                    
                except Exception as e:
                    error_msg = f"验证表 {table_name} 失败: {str(e)}"
                    result['issues'].append(error_msg)
                    result['verification_passed'] = False
                    logger.error(error_msg)
        
        return result
    
    def fix_missing_timestamps(self, table_name: Optional[str] = None) -> Dict[str, Any]:
        """
        修复缺失的时间戳
        
        Args:
            table_name: 指定表名，如果为None则处理所有表
            
        Returns:
            Dict: 修复结果
        """
        if table_name:
            tables_to_fix = [table_name]
        else:
            tables_to_fix = ['user', 'category', 'website', 'tag', 'invitation_code',
                           'background', 'operation_log', 'deadlink_check']
        
        result = {
            'success': True,
            'tables_fixed': 0,
            'records_fixed': 0,
            'errors': [],
            'details': {}
        }
        
        current_time = datetime.utcnow().isoformat()
        
        with self.engine.connect() as conn:
            for table in tables_to_fix:
                try:
                    if not self._table_has_updated_at(conn, table):
                        continue
                    
                    # 修复缺失的updated_at字段
                    sql = f"""
                        UPDATE {table} 
                        SET updated_at = '{current_time}'
                        WHERE updated_at IS NULL
                    """
                    
                    with conn.begin():
                        exec_result = conn.execute(text(sql))
                        fixed_count = exec_result.rowcount
                    
                    result['tables_fixed'] += 1
                    result['records_fixed'] += fixed_count
                    result['details'][table] = fixed_count
                    
                    if fixed_count > 0:
                        logger.info(f"表 {table} 修复了 {fixed_count} 条记录的 updated_at 字段")
                    
                except Exception as e:
                    error_msg = f"修复表 {table} 失败: {str(e)}"
                    result['errors'].append(error_msg)
                    result['success'] = False
                    logger.error(error_msg)
        
        return result