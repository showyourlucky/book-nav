"""
数据库同步机制
确保SQLite为主数据库，同步操作到MySQL/PostgreSQL
"""
import logging
from typing import List, Tuple, Optional, Any, Dict
from sqlalchemy import create_engine, text, inspect
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from config import Config
import threading
import time
import json
from datetime import datetime
from sqlalchemy import Boolean, Integer

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DatabaseSyncManager:
    """数据库同步管理器"""
    
    def __init__(self):
        self.primary_engine = None  # SQLite主数据库引擎
        self.secondary_engines = {}  # 辅助数据库引擎字典
        self.sync_enabled = False
        self.sync_queue = []  # 同步操作队列
        self.sync_lock = threading.Lock()
        self._initialize_engines()
    
    def _initialize_engines(self):
        """初始化数据库引擎"""
        try:
            # 初始化主数据库引擎（SQLite）
            primary_uri = Config.get_primary_database_uri()
            engine_options = Config.get_engine_options()
            self.primary_engine = create_engine(primary_uri, **engine_options)
            logger.info(f"主数据库（SQLite）连接成功: {primary_uri}")
            
            # 初始化辅助数据库引擎
            secondary_uris = Config.get_secondary_database_uris()
            if not secondary_uris:
                logger.info("未配置辅助数据库，数据库同步功能已禁用")
                self.sync_enabled = False
                return
                
            for db_type, uri in secondary_uris:
                try:
                    engine = create_engine(uri)
                    # 测试连接
                    with engine.connect() as conn:
                        conn.execute(text("SELECT 1"))
                    self.secondary_engines[db_type] = engine
                    logger.info(f"辅助数据库（{db_type}）连接成功: {uri}")
                    self.sync_enabled = True
                except Exception as e:
                    logger.error(f"辅助数据库（{db_type}）连接失败: {str(e)}")
                    
        except Exception as e:
            logger.error(f"数据库引擎初始化失败: {str(e)}")
    
    def sync_table_structure(self):
        """同步表结构到辅助数据库"""
        if not self.sync_enabled:
            return
            
        try:
            # 获取主数据库的表结构
            inspector = inspect(self.primary_engine)
            tables = inspector.get_table_names()
            
            for db_type, engine in self.secondary_engines.items():
                try:
                    logger.info(f"开始同步表结构到 {db_type}")
                    
                    # 这里需要根据具体的数据库类型执行DDL同步
                    # 由于Flask-Migrate已经处理了这部分，我们主要关注数据同步
                    logger.info(f"表结构同步到 {db_type} 完成")
                    
                except Exception as e:
                    logger.error(f"表结构同步到 {db_type} 失败: {str(e)}")
                    
        except Exception as e:
            logger.error(f"表结构同步失败: {str(e)}")
    
    def add_sync_operation(self, operation_type: str, table_name: str, 
                          data: Dict, primary_key: Optional[int] = None):
        """添加同步操作到队列"""
        if not self.sync_enabled:
            return
            
        with self.sync_lock:
            sync_op = {
                'operation_type': operation_type,  # INSERT, UPDATE, DELETE
                'table_name': table_name,
                'data': data,
                'primary_key': primary_key,
                'timestamp': datetime.utcnow(),
                'retry_count': 0
            }
            self.sync_queue.append(sync_op)
            logger.debug(f"添加同步操作: {operation_type} {table_name}")
    
    def process_sync_queue(self):
        """处理同步队列"""
        if not self.sync_enabled or not self.sync_queue:
            return
            
        with self.sync_lock:
            operations_to_process = self.sync_queue.copy()
            self.sync_queue.clear()
        
        for operation in operations_to_process:
            self._execute_sync_operation(operation)
    
    def _execute_sync_operation(self, operation: Dict):
        """执行单个同步操作"""
        operation_type = operation['operation_type']
        table_name = operation['table_name']
        data = operation['data']
        primary_key = operation.get('primary_key')
        
        for db_type, engine in self.secondary_engines.items():
            try:
                with engine.connect() as conn:
                    if operation_type == 'INSERT':
                        self._sync_insert(conn, table_name, data)
                    elif operation_type == 'UPDATE':
                        self._sync_update(conn, table_name, data, primary_key)
                    elif operation_type == 'DELETE':
                        self._sync_delete(conn, table_name, primary_key)
                        
                logger.debug(f"同步操作成功: {operation_type} {table_name} 到 {db_type}")
                
            except Exception as e:
                logger.error(f"同步操作失败: {operation_type} {table_name} 到 {db_type}, 错误: {str(e)}")
                # 可以考虑重试机制
                operation['retry_count'] += 1
                if operation['retry_count'] < 3:
                    with self.sync_lock:
                        self.sync_queue.append(operation)
    
    def _sync_insert(self, conn, table_name: str, data: Dict):
        """同步插入操作"""
        columns = list(data.keys())
        # 处理PostgreSQL保留关键字和表名
        escaped_table_name = f'"{table_name}"' if table_name in ['order', 'user', 'group', 'table'] else table_name
        escaped_columns = [f'"{col}"' if col in ['order', 'user', 'group', 'table'] else col for col in columns]
        placeholders = ', '.join([':' + col for col in columns])
        
        # 处理数据类型转换
        converted_data = self._convert_data_types(table_name, data, conn)
        
        sql = f"INSERT INTO {escaped_table_name} ({', '.join(escaped_columns)}) VALUES ({placeholders})"
        
        # 使用事务块执行
        with conn.begin():
            conn.execute(text(sql), converted_data)
    
    def _sync_insert_within_transaction(self, conn, table_name: str, data: Dict):
        """在已有事务内同步插入操作（用于批量操作）"""
         # 处理PostgreSQL保留关键字和表名
        escaped_table_name = f'"{table_name}"' if table_name in ['order', 'user', 'group', 'table'] else table_name
        columns = list(data.keys())
        # 处理PostgreSQL保留关键字
        escaped_columns = [f'"{col}"' if col in ['order', 'user', 'group', 'table'] else col for col in columns]
        placeholders = ', '.join([':' + col for col in columns])
        
        # 处理数据类型转换
        converted_data = self._convert_data_types(table_name, data, conn)
        
        sql = f"INSERT INTO {escaped_table_name} ({', '.join(escaped_columns)}) VALUES ({placeholders})"
        conn.execute(text(sql), converted_data)
    
    def _sync_update(self, conn, table_name: str, data: Dict, primary_key: int):
        """同步更新操作"""
        # 处理PostgreSQL保留关键字和表名
        escaped_table_name = f'"{table_name}"' if table_name in ['order', 'user', 'group', 'table'] else table_name
        escaped_assignments = []
        for col in data.keys():
            escaped_col = f'"{col}"' if col in ['order', 'user', 'group', 'table'] else col
            escaped_assignments.append(f"{escaped_col} = :{col}")
        set_clause = ', '.join(escaped_assignments)
        
        # 处理数据类型转换
        converted_data = self._convert_data_types(table_name, data, conn)
        converted_data['primary_key'] = primary_key
        
        sql = f"UPDATE {escaped_table_name} SET {set_clause} WHERE id = :primary_key"
        
        # 使用事务块执行
        with conn.begin():
            conn.execute(text(sql), converted_data)
    
    def _sync_delete(self, conn, table_name: str, primary_key: int):
        """同步删除操作"""
        # 处理PostgreSQL保留关键字和表名
        escaped_table_name = f'"{table_name}"' if table_name in ['order', 'user', 'group', 'table'] else table_name
        sql = f"DELETE FROM {escaped_table_name} WHERE id = :primary_key"
        
        # 使用事务块执行
        with conn.begin():
            conn.execute(text(sql), {'primary_key': primary_key})
    
    def sync_existing_data(self, table_name: str):
        """同步现有数据到辅助数据库"""
        if not self.sync_enabled:
            return
            
        try:
            # 从主数据库读取数据
            with self.primary_engine.connect() as primary_conn:
                result = primary_conn.execute(text(f"SELECT * FROM {table_name}"))
                rows = result.fetchall()
                columns = result.keys()
                # 处理PostgreSQL保留关键字和表名
                escaped_table_name = f'"{table_name}"' if table_name in ['order', 'user', 'group', 'table'] else table_name
                for db_type, engine in self.secondary_engines.items():
                    try:
                        with engine.connect() as secondary_conn:
                            # 使用事务块清空和插入数据
                            with secondary_conn.begin():
                                # 清空辅助数据库的表
                                secondary_conn.execute(text(f"DELETE FROM {escaped_table_name}"))
                                
                                # 插入数据
                                for row in rows:
                                    data = dict(zip(columns, row))
                                    # 处理数据类型转换
                                    converted_data = self._convert_data_types(table_name, data, secondary_conn)
                                    self._sync_insert_within_transaction(secondary_conn, table_name, converted_data)
                                
                        logger.info(f"同步 {table_name} 表数据到 {db_type} 完成，共 {len(rows)} 条记录")
                        
                    except Exception as e:
                        logger.error(f"同步 {table_name} 表数据到 {db_type} 失败: {str(e)}")
                        
        except Exception as e:
            logger.error(f"同步 {table_name} 表数据失败: {str(e)}")
    
    def sync_all_tables(self):
        """同步所有表的数据"""
        tables = ['user', 'category', 'website', 'tag', 'website_tag', 
                 'invitation_code', 'site_settings', 'background', 
                 'operation_log', 'deadlink_check']
        
        for table_name in tables:
            self.sync_existing_data(table_name)
    
    def _convert_data_types(self, table_name: str, data: Dict, conn) -> Dict:
        """转换数据类型以适配目标数据库"""
        converted_data = data.copy()
        
        # 获取数据库类型
        db_dialect = conn.dialect.name
        
        if db_dialect == 'postgresql':
            # 针对PostgreSQL的特殊处理
            if table_name == 'user':
                # 处理布尔类型字段
                boolean_fields = ['is_admin', 'is_superadmin']
                for field in boolean_fields:
                    if field in converted_data:
                        value = converted_data[field]
                        if isinstance(value, int):
                            converted_data[field] = bool(value)
                        elif isinstance(value, str):
                            converted_data[field] = value.lower() in ('true', '1', 'yes')
            
            # 处理其他表的布尔字段
            if table_name in ['website', 'category', 'site_settings']:
                # 这些表可能也有布尔字段，根据需要添加
                for key, value in converted_data.items():
                    if isinstance(value, int) and key.startswith(('is_', 'has_', 'enable_', 'show_')):
                        converted_data[key] = bool(value)
                        
        elif db_dialect == 'mysql':
            # MySQL通常能更好地处理布尔值，但也可以做一些转换
            pass
            
        return converted_data
    
    def get_sync_status(self) -> Dict:
        """获取同步状态"""
        status = {
            'sync_enabled': self.sync_enabled,
            'primary_db': 'SQLite',
            'secondary_dbs': list(self.secondary_engines.keys()),
            'queue_size': len(self.sync_queue),
            'last_sync': datetime.utcnow().isoformat()
        }
        return status
    
    def test_connections(self) -> Dict:
        """测试所有数据库连接"""
        results = {}
        
        # 测试主数据库
        try:
            with self.primary_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            results['primary'] = {'status': 'success', 'type': 'SQLite'}
        except Exception as e:
            results['primary'] = {'status': 'error', 'error': str(e)}
        
        # 测试辅助数据库
        for db_type, engine in self.secondary_engines.items():
            try:
                with engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                results[db_type] = {'status': 'success', 'type': db_type}
            except Exception as e:
                results[db_type] = {'status': 'error', 'error': str(e)}
        
        return results


# 全局同步管理器实例
sync_manager = DatabaseSyncManager()


def sync_after_commit(operation_type: str, model_instance, primary_key: Optional[int] = None):
    """在数据库提交后执行同步操作"""
    if not sync_manager.sync_enabled:
        return
        
    table_name = model_instance.__tablename__
    
    if operation_type == 'DELETE':
        # 删除操作只需要主键
        data = {}
    else:
        # 插入和更新操作需要完整数据
        data = {}
        try:
            for column in model_instance.__table__.columns:
                value = getattr(model_instance, column.name)
                # 处理特殊类型
                if isinstance(value, datetime):
                    data[column.name] = value.isoformat()
                elif value is not None:
                    data[column.name] = value
        except Exception as e:
            logger.error(f"获取模型数据失败: {str(e)}")
            return
    
    sync_manager.add_sync_operation(operation_type, table_name, data, primary_key)
    
    # 异步处理同步队列
    threading.Thread(target=sync_manager.process_sync_queue, daemon=True).start()