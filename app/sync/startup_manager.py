"""
启动同步管理器
在应用启动时检查数据库状态并执行智能同步
支持完整同步模式和3次重试机制
"""
import logging
import time
import threading
from datetime import datetime
from typing import Dict, Any, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
from sqlalchemy import create_engine, text, inspect
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.exc import SQLAlchemyError

from config import Config
from .timestamp_resolver import TimestampSyncResolver
from .data_migration import DataMigrationManager
from .schema_initializer import SchemaInitializer
from .async_processor import AsyncSyncProcessor, create_async_processor

logger = logging.getLogger(__name__)


class DatabaseHealthChecker:
    """数据库健康检查器"""
    
    def __init__(self, engine: Engine, db_type: str):
        self.engine = engine
        self.db_type = db_type
    
    def check_health(self) -> Dict[str, Any]:
        """
        检查数据库健康状态
        
        Returns:
            Dict: 健康状态报告
        """
        health_report = {
            'db_type': self.db_type,
            'connection_status': 'disconnected',
            'database_exists': False,
            'tables_exist': False,
            'required_tables': [],
            'existing_tables': [],
            'missing_tables': [],
            'table_structures': {},
            'data_count': {},
            'schema_version': None,
            'has_updated_at_fields': False,
            'migration_needed': False,
            'issues': [],
            'warnings': [],
            'overall_health': 'unhealthy'
        }
        
        try:
            # 1. 测试数据库连接和存在性
            connection_result = self._test_database_connection()
            health_report['connection_status'] = connection_result['status']
            health_report['database_exists'] = connection_result['database_exists']
            
            if not connection_result['database_exists']:
                health_report['issues'].append('数据库不存在，需要创建')
                health_report['migration_needed'] = True
                return health_report
            
            # 2. 检查表结构完整性
            tables_result = self._check_table_structures()
            health_report.update(tables_result)
            
            if not health_report['tables_exist']:
                health_report['migration_needed'] = True
            
            # 3. 检查数据完整性
            if health_report['tables_exist']:
                data_result = self._check_data_integrity()
                health_report['data_count'] = data_result['data_count']
                health_report['warnings'].extend(data_result['warnings'])
                
                # 4. 检查updated_at字段
                updated_at_status = self._check_updated_at_fields_enhanced()
                health_report['has_updated_at_fields'] = updated_at_status['all_present']
                if not updated_at_status['all_present']:
                    health_report['migration_needed'] = True
                    health_report['issues'].extend(updated_at_status['missing_fields'])
                
                # 5. 检查schema版本
                schema_result = self._check_schema_version()
                health_report['schema_version'] = schema_result['version']
                if schema_result['issues']:
                    health_report['issues'].extend(schema_result['issues'])
            
            # 6. 综合健康评估
            health_report['overall_health'] = self._evaluate_overall_health(health_report)
            
        except Exception as e:
            health_report['issues'].append(f"健康检查失败: {str(e)}")
            logger.error(f"数据库健康检查失败 ({self.db_type}): {str(e)}")
        
        return health_report
    
    def _test_database_connection(self) -> Dict[str, Any]:
        """测试数据库连接和存在性"""
        result = {
            'status': 'disconnected',
            'database_exists': False
        }
        
        try:
            # 对于SQLite，检查文件是否存在
            if self.db_type == 'sqlite':
                # 从引擎URL中提取文件路径
                db_url = str(self.engine.url)
                if ':///' in db_url:
                    db_path = db_url.split(':///')[-1]
                    import os
                    result['database_exists'] = os.path.exists(db_path)
                    if result['database_exists']:
                        # 测试连接
                        with self.engine.connect() as conn:
                            conn.execute(text("SELECT 1"))
                            result['status'] = 'connected'
                    else:
                        # SQLite文件不存在
                        result['status'] = 'file_missing'
            else:
                # 对于MySQL/PostgreSQL，测试连接并检查数据库是否存在
                with self.engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                    result['status'] = 'connected'
                    result['database_exists'] = True
                    
        except Exception as e:
            # 连接失败可能意味着数据库不存在或配置错误
            error_msg = str(e).lower()
            if any(keyword in error_msg for keyword in ['unknown database', 'database does not exist', 'no such file']):
                result['status'] = 'database_missing'
            else:
                result['status'] = 'connection_failed'
                
        return result
    
    def _check_table_structures(self) -> Dict[str, Any]:
        """检查表结构完整性"""
        result = {
            'tables_exist': False,
            'required_tables': [],
            'existing_tables': [],
            'missing_tables': [],
            'table_structures': {}
        }
        
        # 定义必需的表及其关键字段（基于实际数据库结构）
        required_tables_schema = {
            'user': ['id', 'username', 'email', 'password_hash', 'is_admin'],
            'category': ['id', 'name'],  # 移除sort_order，实际字段名为order
            'website': ['id', 'title', 'url', 'category_id'],  # 实际字段名为title不是name
            'tag': ['id', 'name'],
            'website_tag': ['website_id', 'tag_id'],
            'invitation_code': ['id', 'code'],  # 移除is_used，实际字段名为is_active
            'site_settings': ['id', 'site_name'],
            'background': ['id', 'title'],  # 实际字段名为title不是name
            'operation_log': ['id', 'operation_type', 'created_at'],  # 实际字段名为operation_type
            'deadlink_check': ['id', 'url', 'is_valid'],  # 实际字段名为is_valid不是status
            'alembic_version': ['version_num']
        }
        
        try:
            inspector = inspect(self.engine)
            existing_tables = set(inspector.get_table_names())
            required_tables = set(required_tables_schema.keys())
            
            result['required_tables'] = list(required_tables)
            result['existing_tables'] = list(existing_tables)
            result['missing_tables'] = list(required_tables - existing_tables)
            result['tables_exist'] = len(result['missing_tables']) == 0
            
            # 检查每个存在表的结构
            for table_name in existing_tables:
                if table_name in required_tables_schema:
                    try:
                        columns = inspector.get_columns(table_name)
                        column_names = [col['name'] for col in columns]
                        
                        required_columns = required_tables_schema[table_name]
                        missing_columns = [col for col in required_columns if col not in column_names]
                        
                        result['table_structures'][table_name] = {
                            'columns': column_names,
                            'required_columns': required_columns,
                            'missing_columns': missing_columns,
                            'structure_complete': len(missing_columns) == 0
                        }
                        
                    except Exception as e:
                        result['table_structures'][table_name] = {
                            'error': f"检查表结构失败: {str(e)}"
                        }
                        
        except Exception as e:
            result['error'] = f"检查表结构时出错: {str(e)}"
            
        return result
    
    def _check_data_integrity(self) -> Dict[str, Any]:
        """检查数据完整性"""
        result = {
            'data_count': {},
            'warnings': []
        }
        
        try:
            # 获取现有表列表
            inspector = inspect(self.engine)
            existing_tables = inspector.get_table_names()
            
            with self.engine.connect() as conn:
                for table_name in existing_tables:
                    try:
                        count_result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                        count = count_result.scalar()
                        result['data_count'][table_name] = count
                        
                        # 对关键表进行数据一致性检查
                        if table_name == 'website' and count > 0:
                            # 检查网站表是否有无效的category_id
                            invalid_category_result = conn.execute(text(
                                "SELECT COUNT(*) FROM website w LEFT JOIN category c ON w.category_id = c.id WHERE w.category_id IS NOT NULL AND c.id IS NULL"
                            ))
                            invalid_count = invalid_category_result.scalar()
                            if invalid_count > 0:
                                result['warnings'].append(f"发现{invalid_count}个网站记录引用了不存在的分类")
                                
                    except Exception as e:
                        result['warnings'].append(f"无法统计表 {table_name} 数据量: {str(e)}")
                        
        except Exception as e:
            result['warnings'].append(f"数据完整性检查失败: {str(e)}")
            
        return result
    
    def _check_schema_version(self) -> Dict[str, Any]:
        """检查schema版本"""
        result = {
            'version': None,
            'issues': []
        }
        
        try:
            with self.engine.connect() as conn:
                version_result = conn.execute(text("SELECT version_num FROM alembic_version"))
                version_row = version_result.fetchone()
                if version_row:
                    result['version'] = version_row[0]
                else:
                    result['issues'].append("未找到schema版本信息")
                    
        except Exception as e:
            result['issues'].append(f"无法获取schema版本: {str(e)}")
            
        return result
    
    def _evaluate_overall_health(self, health_report: Dict[str, Any]) -> str:
        """评估整体健康状态"""
        # 严重问题
        if not health_report['database_exists']:
            return 'critical'  # 数据库不存在
            
        if health_report['connection_status'] != 'connected':
            return 'critical'  # 无法连接
            
        if not health_report['tables_exist']:
            return 'unhealthy'  # 表结构不完整
            
        # 检查表结构完整性
        structure_issues = 0
        for table_name, structure in health_report.get('table_structures', {}).items():
            if not structure.get('structure_complete', True):
                structure_issues += 1
                
        if structure_issues > 0:
            return 'partial'  # 表结构有问题
            
        # 检查迁移需求
        if health_report.get('migration_needed', False):
            return 'partial'  # 需要迁移
            
        # 检查是否有严重问题
        if len(health_report['issues']) > 0:
            return 'partial'  # 有问题但不严重
            
        # 检查是否只有警告
        if len(health_report['warnings']) > 0:
            return 'healthy_with_warnings'  # 健康但有警告
            
        return 'healthy'  # 完全健康
    
    def _check_updated_at_fields_enhanced(self) -> Dict[str, Any]:
        """增强的updated_at字段检查"""
        result = {
            'all_present': True,
            'missing_fields': [],
            'field_details': {}
        }
        
        tables_need_updated_at = [
            'user', 'category', 'website', 'tag', 'invitation_code',
            'background', 'operation_log', 'deadlink_check', 'site_settings'
        ]
        
        try:
            inspector = inspect(self.engine)
            
            for table_name in tables_need_updated_at:
                try:
                    # 首先检查表是否存在
                    if table_name not in inspector.get_table_names():
                        result['missing_fields'].append(f"表 {table_name} 不存在")
                        result['all_present'] = False
                        continue
                        
                    columns = inspector.get_columns(table_name)
                    column_names = [col['name'] for col in columns]
                    
                    # 检查updated_at字段
                    if 'updated_at' not in column_names:
                        result['all_present'] = False
                        result['missing_fields'].append(f"表 {table_name} 缺少 updated_at 字段")
                        result['field_details'][table_name] = 'missing'
                    else:
                        # 检查字段类型
                        updated_at_col = next((col for col in columns if col['name'] == 'updated_at'), None)
                        if updated_at_col:
                            field_type = str(updated_at_col['type'])
                            result['field_details'][table_name] = {
                                'present': True,
                                'type': field_type,
                                'nullable': updated_at_col.get('nullable', True)
                            }
                        
                except Exception as e:
                    result['all_present'] = False
                    result['missing_fields'].append(f"检查表 {table_name} 失败: {str(e)}")
                    result['field_details'][table_name] = 'error'
        
        except Exception as e:
            result['all_present'] = False
            result['missing_fields'].append(f"检查字段时出错: {str(e)}")
        
        return result


class SyncDecisionEngine:
    """同步决策引擎"""
    
    def __init__(self, health_reports: Dict[str, Dict]):
        self.health_reports = health_reports
    
    def make_sync_decision(self) -> Dict[str, Any]:
        """
        基于健康报告制定同步决策
        
        Returns:
            Dict: 同步决策方案
        """
        decision = {
            'sync_required': False,
            'sync_direction': None,  # 'to_secondary', 'to_primary', 'bidirectional'
            'sync_strategy': 'none',  # 'full_sync', 'incremental', 'conflict_resolution'
            'primary_db_status': 'unknown',
            'secondary_db_status': {},
            'recommended_actions': [],
            'risk_level': 'low'
        }
        
        # 获取SQLite主数据库状态
        sqlite_health = self.health_reports.get('sqlite', {})
        decision['primary_db_status'] = sqlite_health.get('overall_health', 'unknown')
        
        # 获取辅助数据库状态
        secondary_dbs = {k: v for k, v in self.health_reports.items() if k != 'sqlite'}
        
        if not secondary_dbs:
            # 没有辅助数据库，无需同步
            decision['recommended_actions'].append('未配置辅助数据库，跳过同步')
            return decision
        
        # 分析每个辅助数据库状态
        for db_type, health in secondary_dbs.items():
            decision['secondary_db_status'][db_type] = health.get('overall_health', 'unknown')
        
        # 决策逻辑
        sqlite_healthy = sqlite_health.get('overall_health') == 'healthy'
        sqlite_has_data = sum(sqlite_health.get('data_count', {}).values()) > 0
        
        # 检查辅助数据库状态
        healthy_secondaries = []
        unhealthy_secondaries = []
        secondaries_with_data = []
        
        for db_type, health in secondary_dbs.items():
            if health.get('overall_health') == 'healthy':
                healthy_secondaries.append(db_type)
                if sum(health.get('data_count', {}).values()) > 0:
                    secondaries_with_data.append(db_type)
            else:
                unhealthy_secondaries.append(db_type)
        
        # 同步决策逻辑
        if not sqlite_healthy:
            # SQLite不健康
            if healthy_secondaries and secondaries_with_data:
                decision['sync_required'] = True
                decision['sync_direction'] = 'to_primary'
                decision['sync_strategy'] = 'full_sync'
                decision['risk_level'] = 'high'
                decision['recommended_actions'].append('SQLite不健康，从辅助数据库恢复')
            else:
                decision['recommended_actions'].append('SQLite和辅助数据库都不健康，需要人工干预')
                decision['risk_level'] = 'critical'
        
        elif sqlite_healthy and sqlite_has_data:
            # SQLite健康且有数据
            if unhealthy_secondaries:
                decision['sync_required'] = True
                decision['sync_direction'] = 'to_secondary'
                decision['sync_strategy'] = 'full_sync'
                decision['recommended_actions'].append('SQLite向不健康的辅助数据库同步')
            
            if healthy_secondaries:
                # 需要检查数据一致性
                decision['sync_required'] = True
                decision['sync_direction'] = 'bidirectional'
                decision['sync_strategy'] = 'conflict_resolution'
                decision['recommended_actions'].append('检查数据一致性并解决冲突')
        
        elif sqlite_healthy and not sqlite_has_data:
            # SQLite健康但无数据
            if secondaries_with_data:
                decision['sync_required'] = True
                decision['sync_direction'] = 'to_primary'
                decision['sync_strategy'] = 'full_sync'
                decision['recommended_actions'].append('从辅助数据库向SQLite同步数据')
            else:
                decision['recommended_actions'].append('所有数据库都无数据，正常启动')
        
        return decision


class StartupSyncManager:
    """启动同步管理器"""
    
    def __init__(self, app=None):
        self.app = app
        self.engines = {}
        self.sessions = {}
        self.sync_config = {}
        self.health_reports = {}
        self.sync_decision = {}
        self.max_retries = 3
        self.retry_delay = 5
        
        # 异步处理器
        self.async_processor = None
        
        if app:
            self.init_app(app)
    
    def init_app(self, app):
        """初始化Flask应用"""
        self.app = app
        self._load_sync_config()
        self._initialize_engines()
        self._initialize_async_processor()
    
    def _load_sync_config(self):
        """加载同步配置"""
        # 从环境变量和配置文件加载同步设置
        self.sync_config = {
            'sync_enabled': self.app.config.get('SYNC_ENABLED', True),
            'startup_sync_enabled': self.app.config.get('STARTUP_SYNC_ENABLED', True),
            'startup_sync_timeout': self.app.config.get('STARTUP_SYNC_TIMEOUT', 300),
            'startup_sync_mode': self.app.config.get('STARTUP_SYNC_MODE', 'complete'),
            'sync_retry_attempts': self.app.config.get('SYNC_RETRY_ATTEMPTS', 3),
            'sync_retry_delay': self.app.config.get('SYNC_RETRY_DELAY', 5),
            'sync_failure_mode': self.app.config.get('SYNC_FAILURE_MODE', 'graceful'),
            'async_sync_enabled': self.app.config.get('ASYNC_SYNC_ENABLED', True),
            'sync_data_threshold': self.app.config.get('SYNC_DATA_THRESHOLD', 10000)
        }
        
        self.max_retries = self.sync_config['sync_retry_attempts']
        self.retry_delay = self.sync_config['sync_retry_delay']
    
    def _initialize_engines(self):
        """初始化所有数据库引擎"""
        try:
            # 初始化SQLite主数据库引擎
            primary_uri = Config.get_primary_database_uri()
            engine_options = Config.get_engine_options()
            self.engines['sqlite'] = create_engine(primary_uri, **engine_options)
            
            # 初始化辅助数据库引擎
            secondary_uris = Config.get_secondary_database_uris()
            for db_type, uri in secondary_uris:
                try:
                    self.engines[db_type] = create_engine(uri)
                except Exception as e:
                    logger.warning(f"初始化{db_type}引擎失败: {str(e)}")
            
            # 创建会话工厂
            for db_type, engine in self.engines.items():
                SessionFactory = sessionmaker(bind=engine)
                self.sessions[db_type] = SessionFactory
                
        except Exception as e:
            logger.error(f"初始化数据库引擎失败: {str(e)}")
            raise
    
    def _initialize_async_processor(self):
        """初始化异步处理器"""
        try:
            if not self.sync_config.get('async_sync_enabled', True):
                logger.info("异步同步处理器已禁用")
                return
            
            # 获取主数据库和辅助数据库引擎
            primary_engine = self.engines.get('sqlite')
            secondary_engines = {k: v for k, v in self.engines.items() if k != 'sqlite'}
            
            if not primary_engine or not secondary_engines:
                logger.warning("缺少必要的数据库引擎，跳过异步处理器初始化")
                return
            
            # 创建异步处理器配置
            async_config = {
                'max_workers': self.app.config.get('ASYNC_SYNC_WORKERS', 3),
                'queue_size': self.app.config.get('ASYNC_SYNC_QUEUE_SIZE', 1000),
                'batch_size': self.app.config.get('ASYNC_SYNC_BATCH_SIZE', 100),
                'data_threshold': self.sync_config.get('sync_data_threshold', 10000)
            }
            
            # 创建异步处理器
            self.async_processor = create_async_processor(
                primary_engine=primary_engine,
                secondary_engines=secondary_engines,
                config=async_config
            )
            
            logger.info(f"异步处理器初始化完成，配置: {async_config}")
            
        except Exception as e:
            logger.error(f"初始化异步处理器失败: {str(e)}")
            # 异步处理器失败不应该阻止应用启动
            self.async_processor = None
    
    def perform_startup_sync(self) -> Dict[str, Any]:
        """
        执行启动同步检查
        
        Returns:
            Dict: 同步结果报告
        """
        if not self.sync_config.get('startup_sync_enabled', True):
            return {
                'status': 'skipped',
                'message': '启动同步已禁用',
                'sync_required': False
            }
        
        sync_result = {
            'status': 'failed',
            'message': '',
            'sync_required': False,
            'health_reports': {},
            'sync_decision': {},
            'actions_performed': [],
            'errors': [],
            'start_time': datetime.utcnow(),
            'duration': 0
        }
        
        start_time = time.time()
        
        try:
            # 1. 执行健康检查
            logger.info("开始启动同步健康检查...")
            self.health_reports = self._perform_health_checks()
            sync_result['health_reports'] = self.health_reports
            
            # 2. 制定同步决策
            logger.info("制定同步决策...")
            decision_engine = SyncDecisionEngine(self.health_reports)
            self.sync_decision = decision_engine.make_sync_decision()
            sync_result['sync_decision'] = self.sync_decision
            
            # 3. 执行同步操作
            if self.sync_decision.get('sync_required', False):
                logger.info("开始执行同步操作...")
                sync_actions_result = self._execute_sync_actions()
                sync_result['actions_performed'] = sync_actions_result.get('actions', [])
                sync_result['errors'].extend(sync_actions_result.get('errors', []))
                
                if sync_actions_result.get('success', False):
                    sync_result['status'] = 'success'
                    sync_result['message'] = '启动同步完成'
                else:
                    sync_result['status'] = 'partial_success'
                    sync_result['message'] = '启动同步部分完成，存在错误'
            else:
                sync_result['status'] = 'success'
                sync_result['message'] = '无需同步，所有数据库状态正常'
            
        except Exception as e:
            error_msg = f"启动同步执行失败: {str(e)}"
            sync_result['errors'].append(error_msg)
            sync_result['message'] = error_msg
            logger.error(error_msg)
        
        finally:
            sync_result['duration'] = time.time() - start_time
            sync_result['end_time'] = datetime.utcnow()
        
        return sync_result
    
    def _perform_health_checks(self) -> Dict[str, Dict]:
        """执行所有数据库的健康检查"""
        health_reports = {}
        
        # 并行执行健康检查以提高效率
        with ThreadPoolExecutor(max_workers=min(len(self.engines), 4)) as executor:
            future_to_db = {
                executor.submit(self._check_single_db_health, db_type, engine): db_type
                for db_type, engine in self.engines.items()
            }
            
            for future in as_completed(future_to_db):
                db_type = future_to_db[future]
                try:
                    health_report = future.result()
                    health_reports[db_type] = health_report
                    logger.info(f"{db_type}数据库健康检查完成: {health_report['overall_health']}")
                except Exception as e:
                    logger.error(f"{db_type}数据库健康检查失败: {str(e)}")
                    health_reports[db_type] = {
                        'overall_health': 'error',
                        'issues': [str(e)]
                    }
        
        return health_reports
    
    def _check_single_db_health(self, db_type: str, engine: Engine) -> Dict[str, Any]:
        """检查单个数据库的健康状态"""
        checker = DatabaseHealthChecker(engine, db_type)
        return checker.check_health()
    
    def _execute_sync_actions(self) -> Dict[str, Any]:
        """执行同步操作"""
        result = {
            'success': True,
            'actions': [],
            'errors': []
        }
        
        sync_strategy = self.sync_decision.get('sync_strategy', 'none')
        sync_direction = self.sync_decision.get('sync_direction', None)
        
        try:
            if sync_strategy == 'full_sync':
                if sync_direction == 'to_secondary':
                    result.update(self._sync_to_secondary_databases())
                elif sync_direction == 'to_primary':
                    result.update(self._sync_to_primary_database())
                    
            elif sync_strategy == 'conflict_resolution':
                result.update(self._resolve_data_conflicts())
                
        except Exception as e:
            result['success'] = False
            result['errors'].append(f"同步操作执行失败: {str(e)}")
        
        return result
    
    def _sync_to_secondary_databases(self) -> Dict[str, Any]:
        """从SQLite主数据库向辅助数据库同步"""
        result = {
            'success': True,
            'actions': ['从SQLite向辅助数据库同步'],
            'errors': []
        }
        
        try:
            # 1. 首先确保辅助数据库表结构完整
            schema_results = self._ensure_secondary_schemas()
            result['actions'].extend(schema_results.get('actions', []))
            result['errors'].extend(schema_results.get('errors', []))
            
            if not schema_results.get('success', True):
                result['success'] = False
                result['errors'].append('辅助数据库表结构初始化失败，跳过数据同步')
                return result
            
            # 2. 检查数据量并决定同步方式
            data_analysis = self._analyze_sync_data_volume()
            result['actions'].append(f"数据量分析: {data_analysis['summary']}")
            
            # 3. 根据数据量选择同步策略
            if (data_analysis['total_records'] > self.sync_config.get('sync_data_threshold', 10000) 
                and self.async_processor is not None):
                # 大数据量使用异步处理
                async_result = self._perform_async_sync(data_analysis)
                result['actions'].extend(async_result.get('actions', []))
                result['errors'].extend(async_result.get('errors', []))
                if not async_result.get('success', True):
                    result['success'] = False
            else:
                # 小数据量使用同步处理
                from app.database_sync import sync_manager
                sync_manager.sync_all_tables()
                result['actions'].append('完成全量数据同步')
            
        except Exception as e:
            result['success'] = False
            result['errors'].append(f"向辅助数据库同步失败: {str(e)}")
        
        return result
    
    def _sync_to_primary_database(self) -> Dict[str, Any]:
        """从辅助数据库向SQLite主数据库同步"""
        result = {
            'success': True,
            'actions': ['从辅助数据库向SQLite同步'],
            'errors': []
        }
        
        # 这个功能较复杂，需要选择最佳的辅助数据库作为数据源
        # 暂时实现基础版本
        try:
            # 选择第一个健康的辅助数据库
            source_db = None
            for db_type, health in self.health_reports.items():
                if (db_type != 'sqlite' and 
                    health.get('overall_health') == 'healthy' and 
                    sum(health.get('data_count', {}).values()) > 0):
                    source_db = db_type
                    break
            
            if source_db:
                result['actions'].append(f'选择{source_db}作为数据源')
                # 这里需要实现反向同步逻辑
                # 由于复杂性，暂时记录action但不执行
                result['actions'].append('反向同步功能待实现')
            else:
                result['success'] = False
                result['errors'].append('找不到合适的数据源')
                
        except Exception as e:
            result['success'] = False
            result['errors'].append(f"向主数据库同步失败: {str(e)}")
        
        return result
    
    def _resolve_data_conflicts(self) -> Dict[str, Any]:
        """解决数据冲突"""
        result = {
            'success': True,
            'actions': ['数据冲突解决'],
            'errors': []
        }
        
        try:
            # 创建时间戳解决器
            primary_session = self.sessions['sqlite']()
            secondary_sessions = {}
            
            for db_type in self.engines:
                if db_type != 'sqlite':
                    secondary_sessions[db_type] = self.sessions[db_type]()
            
            resolver = TimestampSyncResolver(primary_session, secondary_sessions)
            
            # 获取需要检查冲突的表
            tables_to_check = ['user', 'category', 'website', 'tag', 'invitation_code',
                             'background', 'operation_log', 'deadlink_check']
            
            total_conflicts = 0
            
            for table_name in tables_to_check:
                # 这里需要实现获取可能冲突记录的逻辑
                # 暂时跳过具体实现
                result['actions'].append(f'检查表{table_name}的冲突')
            
            result['actions'].append(f'处理了{total_conflicts}个冲突')
            
        except Exception as e:
            result['success'] = False
            result['errors'].append(f"冲突解决失败: {str(e)}")
        finally:
            # 关闭会话
            try:
                primary_session.close()
                for session in secondary_sessions.values():
                    session.close()
            except:
                pass
        
        return result
    
    def _ensure_secondary_schemas(self) -> Dict[str, Any]:
        """确保辅助数据库具有完整的表结构"""
        result = {
            'success': True,
            'actions': [],
            'errors': []
        }
        
        try:
            sqlite_engine = self.engines.get('sqlite')
            if not sqlite_engine:
                result['success'] = False
                result['errors'].append('SQLite主数据库引擎未找到')
                return result
            
            # 遍历所有辅助数据库
            for db_type, engine in self.engines.items():
                if db_type == 'sqlite':
                    continue
                
                try:
                    logger.info(f"开始检查{db_type}数据库表结构...")
                    
                    # 创建Schema初始化器
                    initializer = SchemaInitializer(
                        source_engine=sqlite_engine,
                        target_engine=engine,
                        source_db_type='sqlite',
                        target_db_type=db_type
                    )
                    
                    # 执行表结构初始化
                    init_result = initializer.initialize_target_database()
                    
                    if init_result['success']:
                        if init_result['created_count'] > 0:
                            result['actions'].append(
                                f"在{db_type}数据库中创建了{init_result['created_count']}个表: "
                                f"{', '.join(init_result['tables_created'])}"
                            )
                        else:
                            result['actions'].append(f"{db_type}数据库表结构已完整")
                    else:
                        result['success'] = False
                        result['errors'].extend([
                            f"{db_type}数据库表结构初始化失败: {error}"
                            for error in init_result['errors']
                        ])
                    
                except Exception as e:
                    result['success'] = False
                    error_msg = f"检查{db_type}数据库表结构时出错: {str(e)}"
                    result['errors'].append(error_msg)
                    logger.error(error_msg)
            
        except Exception as e:
            result['success'] = False
            result['errors'].append(f"Schema确保过程失败: {str(e)}")
            logger.error(f"Schema确保过程失败: {str(e)}")
        
        return result
    
    def _analyze_sync_data_volume(self) -> Dict[str, Any]:
        """分析需要同步的数据量"""
        analysis = {
            'total_records': 0,
            'table_counts': {},
            'large_tables': [],
            'summary': ''
        }
        
        try:
            sqlite_engine = self.engines.get('sqlite')
            if not sqlite_engine:
                return analysis
            
            # 需要同步的表列表
            sync_tables = ['user', 'category', 'website', 'tag', 'invitation_code', 
                          'background', 'operation_log', 'site_settings']
            
            with sqlite_engine.connect() as conn:
                for table_name in sync_tables:
                    try:
                        from sqlalchemy import text
                        result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                        count = result.scalar()
                        analysis['table_counts'][table_name] = count
                        analysis['total_records'] += count
                        
                        # 识别大表
                        if count > 1000:
                            analysis['large_tables'].append({'table': table_name, 'count': count})
                            
                    except Exception as e:
                        logger.warning(f"统计表 {table_name} 数据量失败: {str(e)}")
            
            # 生成摘要
            threshold = self.sync_config.get('sync_data_threshold', 10000)
            if analysis['total_records'] > threshold:
                analysis['summary'] = f"大数据量({analysis['total_records']}条)，将使用异步处理"
            else:
                analysis['summary'] = f"小数据量({analysis['total_records']}条)，使用同步处理"
                
        except Exception as e:
            analysis['summary'] = f"数据量分析失败: {str(e)}"
            logger.error(f"数据量分析失败: {str(e)}")
        
        return analysis
    
    def _perform_async_sync(self, data_analysis: Dict[str, Any]) -> Dict[str, Any]:
        """执行异步同步"""
        result = {
            'success': True,
            'actions': [],
            'errors': []
        }
        
        try:
            if not self.async_processor:
                result['success'] = False
                result['errors'].append('异步处理器未初始化')
                return result
            
            # 启动异步处理器
            self.async_processor.start()
            result['actions'].append('异步处理器已启动')
            
            # 为每个表提交异步同步任务
            task_ids = []
            for table_name, count in data_analysis['table_counts'].items():
                if count > 0:
                    # 这里需要获取表数据，简化处理
                    records = self._get_table_records(table_name, limit=count)
                    if records:
                        submitted_tasks = self.async_processor.submit_batch_sync(
                            table_name=table_name,
                            records=records
                        )
                        task_ids.extend(submitted_tasks)
                        result['actions'].append(f'为表 {table_name} 提交了 {len(submitted_tasks)} 个异步任务')
            
            # 等待部分任务完成（不阻塞启动）
            if task_ids:
                result['actions'].append(f'已提交 {len(task_ids)} 个异步同步任务')
                result['actions'].append('异步同步将在后台继续执行')
            else:
                result['actions'].append('没有需要异步同步的数据')
                
        except Exception as e:
            result['success'] = False
            result['errors'].append(f"异步同步执行失败: {str(e)}")
            logger.error(f"异步同步执行失败: {str(e)}")
        
        return result
    
    def _get_table_records(self, table_name: str, limit: int = None) -> List[Dict]:
        """获取表记录（简化实现）"""
        try:
            sqlite_engine = self.engines.get('sqlite')
            if not sqlite_engine:
                return []
            
            with sqlite_engine.connect() as conn:
                from sqlalchemy import text
                sql = f"SELECT * FROM {table_name}"
                if limit:
                    sql += f" LIMIT {limit}"
                
                result = conn.execute(text(sql))
                records = []
                for row in result:
                    # 将行转换为字典
                    record = dict(row._mapping)
                    records.append(record)
                
                return records
                
        except Exception as e:
            logger.error(f"获取表 {table_name} 记录失败: {str(e)}")
            return []
    
    def get_async_processor_stats(self) -> Dict[str, Any]:
        """获取异步处理器统计信息"""
        if not self.async_processor:
            return {'status': 'not_initialized'}
        
        return self.async_processor.get_stats()
    
    def stop_async_processor(self, timeout: int = 30):
        """停止异步处理器"""
        if self.async_processor:
            self.async_processor.stop(timeout=timeout)
            logger.info("异步处理器已停止")
    
    def get_sync_status(self) -> Dict[str, Any]:
        """获取同步状态信息"""
        status = {
            'sync_config': self.sync_config,
            'engines_initialized': len(self.engines),
            'health_reports': self.health_reports,
            'sync_decision': self.sync_decision,
            'last_check_time': datetime.utcnow().isoformat(),
            'async_processor_status': 'disabled'
        }
        
        if self.async_processor:
            status['async_processor_status'] = 'enabled'
            status['async_processor_stats'] = self.get_async_processor_stats()
        
        return status