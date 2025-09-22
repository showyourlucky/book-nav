#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据库Schema初始化器
确保辅助数据库与主数据库具有相同的表结构
"""

import logging
from typing import Dict, Any, List, Optional
from sqlalchemy import create_engine, MetaData, Table, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.schema import CreateTable

from app.models import db

logger = logging.getLogger(__name__)


class SchemaInitializer:
    """数据库Schema初始化器"""
    
    def __init__(self, source_engine: Engine, target_engine: Engine, 
                 source_db_type: str = 'sqlite', target_db_type: str = 'postgresql'):
        self.source_engine = source_engine
        self.target_engine = target_engine
        self.source_db_type = source_db_type
        self.target_db_type = target_db_type
        
    def initialize_target_database(self) -> Dict[str, Any]:
        """
        初始化目标数据库，确保表结构与源数据库一致
        
        Returns:
            Dict: 初始化结果报告
        """
        result = {
            'success': True,
            'tables_created': [],
            'tables_updated': [],
            'errors': [],
            'warnings': [],
            'total_tables': 0,
            'created_count': 0,
            'updated_count': 0
        }
        
        try:
            # 1. 获取源数据库的表结构
            logger.info(f"开始从{self.source_db_type}获取表结构...")
            source_metadata = self._get_source_metadata()
            
            # 2. 检查目标数据库中缺失的表
            logger.info(f"检查{self.target_db_type}中的表结构...")
            missing_tables = self._find_missing_tables(source_metadata)
            
            result['total_tables'] = len(source_metadata.tables)
            
            if not missing_tables:
                logger.info("目标数据库表结构已完整，无需创建新表")
                return result
            
            # 3. 在目标数据库中创建缺失的表
            logger.info(f"需要创建{len(missing_tables)}个表...")
            creation_result = self._create_missing_tables(source_metadata, missing_tables)
            
            result['tables_created'] = creation_result['created']
            result['errors'].extend(creation_result['errors'])
            result['created_count'] = len(creation_result['created'])
            
            # 4. 验证表创建结果
            if creation_result['errors']:
                result['success'] = False
                logger.error(f"表创建过程中出现{len(creation_result['errors'])}个错误")
            else:
                logger.info(f"成功创建{result['created_count']}个表")
            
        except Exception as e:
            result['success'] = False
            result['errors'].append(f"Schema初始化失败: {str(e)}")
            logger.error(f"Schema初始化失败: {str(e)}")
        
        return result
    
    def _get_source_metadata(self) -> MetaData:
        """获取源数据库的元数据"""
        metadata = MetaData()
        
        try:
            # 反射源数据库的表结构
            metadata.reflect(bind=self.source_engine)
            logger.info(f"成功获取源数据库表结构，共{len(metadata.tables)}个表")
            
            # 过滤掉系统表
            filtered_tables = {}
            for table_name, table in metadata.tables.items():
                if not table_name.startswith('sqlite_'):  # 过滤SQLite系统表
                    filtered_tables[table_name] = table
            
            # 创建新的metadata对象，只包含业务表
            filtered_metadata = MetaData()
            for table_name, table in filtered_tables.items():
                table.to_metadata(filtered_metadata)
            
            return filtered_metadata
            
        except Exception as e:
            logger.error(f"获取源数据库元数据失败: {str(e)}")
            raise
    
    def _find_missing_tables(self, source_metadata: MetaData) -> List[str]:
        """查找目标数据库中缺失的表"""
        missing_tables = []
        
        try:
            # 获取目标数据库现有表列表
            with self.target_engine.connect() as conn:
                # 使用数据库特定的查询获取表列表
                if self.target_db_type.lower() == 'postgresql':
                    query = text("""
                        SELECT table_name 
                        FROM information_schema.tables 
                        WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
                    """)
                elif self.target_db_type.lower() == 'mysql':
                    query = text("SHOW TABLES")
                else:
                    # 对于SQLite或其他数据库，使用通用方法
                    target_metadata = MetaData()
                    target_metadata.reflect(bind=self.target_engine)
                    existing_tables = set(target_metadata.tables.keys())
                    
                    for table_name in source_metadata.tables.keys():
                        if table_name not in existing_tables:
                            missing_tables.append(table_name)
                    
                    return missing_tables
                
                result = conn.execute(query)
                existing_tables = {row[0] for row in result}
                
                # 比较源表和目标表
                for table_name in source_metadata.tables.keys():
                    if table_name not in existing_tables:
                        missing_tables.append(table_name)
                        logger.info(f"发现缺失表: {table_name}")
        
        except Exception as e:
            logger.error(f"检查缺失表时出错: {str(e)}")
            raise
        
        return missing_tables
    
    def _create_missing_tables(self, source_metadata: MetaData, missing_tables: List[str]) -> Dict[str, Any]:
        """在目标数据库中创建缺失的表"""
        result = {
            'created': [],
            'errors': []
        }
        
        # 按依赖关系排序表（先创建无外键依赖的表）
        ordered_tables = self._order_tables_by_dependencies(source_metadata, missing_tables)
        
        # 对于PostgreSQL，每个表使用单独的事务以避免事务中止问题
        for table_name in ordered_tables:
            try:
                with self.target_engine.connect() as conn:
                    trans = conn.begin()
                    try:
                        table = source_metadata.tables[table_name]
                        
                        # 生成适合目标数据库的CREATE TABLE语句
                        create_sql = self._generate_create_table_sql(table)
                        
                        # 执行创建表语句
                        conn.execute(text(create_sql))
                        result['created'].append(table_name)
                        logger.info(f"成功创建表: {table_name}")
                        
                        # 提交当前表的事务
                        trans.commit()
                        
                    except Exception as e:
                        # 回滚当前表的事务
                        trans.rollback()
                        error_msg = f"创建表{table_name}失败: {str(e)}"
                        result['errors'].append(error_msg)
                        logger.error(error_msg)
                        # 继续创建其他表
                        
            except Exception as e:
                error_msg = f"连接数据库创建表{table_name}失败: {str(e)}"
                result['errors'].append(error_msg)
                logger.error(error_msg)
        
        return result
    
    def _order_tables_by_dependencies(self, metadata: MetaData, table_names: List[str]) -> List[str]:
        """根据外键依赖关系对表进行排序"""
        # 更智能的依赖排序算法
        ordered = []
        remaining = table_names.copy()
        max_iterations = len(table_names) * 2  # 防止无限循环
        iteration = 0
        
        while remaining and iteration < max_iterations:
            iteration += 1
            made_progress = False
            
            for table_name in remaining.copy():
                table = metadata.tables[table_name]
                
                # 检查此表的所有外键依赖是否都已创建
                can_create = True
                for fk in table.foreign_keys:
                    referenced_table = fk.column.table.name
                    # 如果引用的表在缺失列表中但还未创建，则不能创建当前表
                    if referenced_table in table_names and referenced_table not in ordered:
                        can_create = False
                        break
                
                if can_create:
                    ordered.append(table_name)
                    remaining.remove(table_name)
                    made_progress = True
            
            # 如果一轮循环没有任何进展，说明可能有循环依赖
            if not made_progress and remaining:
                # 强制添加剩余的表（处理循环依赖或自引用）
                logger.warning(f"检测到可能的循环依赖，强制添加剩余表: {remaining}")
                ordered.extend(remaining)
                break
        
        logger.info(f"表创建顺序: {ordered}")
        return ordered
    
    def _generate_create_table_sql(self, table: Table) -> str:
        """生成适合目标数据库的CREATE TABLE语句"""
        try:
            # 使用SQLAlchemy的CreateTable来生成SQL
            create_table = CreateTable(table)
            
            # 编译为目标数据库方言
            sql = str(create_table.compile(
                dialect=self.target_engine.dialect,
                compile_kwargs={"literal_binds": True}
            ))
            
            # 针对不同数据库类型进行特殊处理
            if self.target_db_type.lower() == 'postgresql':
                # PostgreSQL特殊处理
                sql = self._adapt_sql_for_postgresql(sql, table)
            elif self.target_db_type.lower() == 'mysql':
                # MySQL特殊处理
                sql = self._adapt_sql_for_mysql(sql, table)
            
            return sql
            
        except Exception as e:
            logger.error(f"生成CREATE TABLE语句失败: {str(e)}")
            raise
    
    def _adapt_sql_for_postgresql(self, sql: str, table: Table) -> str:
        """适配PostgreSQL的SQL语句"""
        # 替换SQLite特有的类型为PostgreSQL兼容类型
        adaptations = {
            'INTEGER PRIMARY KEY': 'SERIAL PRIMARY KEY',
            'DATETIME': 'TIMESTAMP',  # 关键修复：PostgreSQL使用TIMESTAMP而不是DATETIME
            'TEXT': 'TEXT',
            'REAL': 'REAL',
            'NUMERIC': 'NUMERIC',
            'BLOB': 'BYTEA',
            'BOOLEAN': 'BOOLEAN',
            'FLOAT': 'REAL'
        }
        
        for sqlite_type, pg_type in adaptations.items():
            sql = sql.replace(sqlite_type, pg_type)
        
        # 只有主键的INTEGER字段才转换为SERIAL，外键保持INTEGER
        import re
        
        # 查找主键定义模式
        primary_key_pattern = r'(\w+)\s+INTEGER\s+NOT\s+NULL,?\s*PRIMARY\s+KEY'
        
        # 替换主键的INTEGER为SERIAL
        def replace_pk_integer(match):
            column_name = match.group(1)
            return f'{column_name} SERIAL PRIMARY KEY'
        
        sql = re.sub(primary_key_pattern, replace_pk_integer, sql, flags=re.IGNORECASE)
        
        # 移除SQLite特有的约束和选项
        sql = sql.replace('AUTOINCREMENT', '')
        
        return sql
    
    def _adapt_sql_for_mysql(self, sql: str, table: Table) -> str:
        """适配MySQL的SQL语句"""
        # 替换SQLite特有的类型为MySQL兼容类型
        adaptations = {
            'INTEGER PRIMARY KEY': 'INT AUTO_INCREMENT PRIMARY KEY',
            'TEXT': 'TEXT',
            'REAL': 'REAL',
            'NUMERIC': 'DECIMAL',
            'BLOB': 'BLOB'
        }
        
        for sqlite_type, mysql_type in adaptations.items():
            sql = sql.replace(sqlite_type, mysql_type)
        
        # 添加ENGINE=InnoDB
        if not sql.strip().endswith(';'):
            sql += ' ENGINE=InnoDB'
        else:
            sql = sql.rstrip(';') + ' ENGINE=InnoDB;'
        
        return sql
    
    def validate_schema_consistency(self) -> Dict[str, Any]:
        """验证源数据库和目标数据库的schema一致性"""
        result = {
            'consistent': True,
            'differences': [],
            'missing_tables': [],
            'extra_tables': [],
            'column_differences': {}
        }
        
        try:
            # 获取两个数据库的元数据
            source_metadata = MetaData()
            source_metadata.reflect(bind=self.source_engine)
            
            target_metadata = MetaData()
            target_metadata.reflect(bind=self.target_engine)
            
            source_tables = set(source_metadata.tables.keys())
            target_tables = set(target_metadata.tables.keys())
            
            # 过滤系统表
            source_tables = {t for t in source_tables if not t.startswith('sqlite_')}
            
            # 检查缺失和多余的表
            result['missing_tables'] = list(source_tables - target_tables)
            result['extra_tables'] = list(target_tables - source_tables)
            
            if result['missing_tables'] or result['extra_tables']:
                result['consistent'] = False
            
            # 检查共同表的列差异
            common_tables = source_tables & target_tables
            for table_name in common_tables:
                source_columns = set(source_metadata.tables[table_name].columns.keys())
                target_columns = set(target_metadata.tables[table_name].columns.keys())
                
                if source_columns != target_columns:
                    result['consistent'] = False
                    result['column_differences'][table_name] = {
                        'missing_columns': list(source_columns - target_columns),
                        'extra_columns': list(target_columns - source_columns)
                    }
            
        except Exception as e:
            result['consistent'] = False
            result['differences'].append(f"Schema一致性检查失败: {str(e)}")
            logger.error(f"Schema一致性检查失败: {str(e)}")
        
        return result


def initialize_secondary_database(primary_engine: Engine, secondary_engine: Engine,
                                primary_type: str = 'sqlite', secondary_type: str = 'postgresql') -> Dict[str, Any]:
    """
    快速初始化辅助数据库的便捷函数
    
    Args:
        primary_engine: 主数据库引擎
        secondary_engine: 辅助数据库引擎
        primary_type: 主数据库类型
        secondary_type: 辅助数据库类型
    
    Returns:
        Dict: 初始化结果
    """
    initializer = SchemaInitializer(primary_engine, secondary_engine, primary_type, secondary_type)
    return initializer.initialize_target_database()