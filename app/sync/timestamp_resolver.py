"""
时间戳同步冲突解决器
实现基于时间戳的数据冲突解决策略
当时间戳相同时，优先保留SQLite主数据库数据
"""
import logging
from datetime import datetime
from typing import Dict, Any, Optional, Tuple, List
from sqlalchemy.orm import Session
from sqlalchemy import text

logger = logging.getLogger(__name__)


class TimestampSyncResolver:
    """时间戳同步冲突解决器"""
    
    def __init__(self, primary_session: Session, secondary_sessions: Dict[str, Session]):
        """
        初始化时间戳同步解决器
        
        Args:
            primary_session: SQLite主数据库会话
            secondary_sessions: 辅助数据库会话字典 {db_type: session}
        """
        self.primary_session = primary_session
        self.secondary_sessions = secondary_sessions
        self.conflict_log = []  # 记录冲突解决日志
    
    def resolve_conflicts(self, table_name: str, record_id: int) -> Dict[str, Any]:
        """
        解决指定记录的时间戳冲突
        
        Args:
            table_name: 表名
            record_id: 记录ID
            
        Returns:
            Dict: 解决结果和最终数据
        """
        try:
            # 1. 获取所有数据库中的记录
            records = self._fetch_records_from_all_dbs(table_name, record_id)
            
            if len(records) <= 1:
                # 无冲突或只有一个数据库有记录
                return self._handle_no_conflict(records, table_name, record_id)
            
            # 2. 分析时间戳冲突
            conflict_analysis = self._analyze_timestamp_conflicts(records, table_name, record_id)
            
            # 3. 根据策略解决冲突
            resolution = self._resolve_by_strategy(conflict_analysis, records)
            
            # 4. 记录冲突日志
            self._log_conflict_resolution(table_name, record_id, conflict_analysis, resolution)
            
            return resolution
            
        except Exception as e:
            logger.error(f"解决时间戳冲突失败 - 表: {table_name}, ID: {record_id}, 错误: {str(e)}")
            return {
                'status': 'error',
                'error': str(e),
                'final_data': None,
                'source_db': None
            }
    
    def _fetch_records_from_all_dbs(self, table_name: str, record_id: int) -> Dict[str, Dict]:
        """从所有数据库获取指定记录"""
        records = {}
        
        # 获取SQLite主数据库记录
        try:
            result = self.primary_session.execute(
                text(f"SELECT * FROM {table_name} WHERE id = :id"),
                {'id': record_id}
            ).fetchone()
            
            if result:
                records['sqlite'] = dict(result._mapping)
                
        except Exception as e:
            logger.warning(f"获取SQLite记录失败 - 表: {table_name}, ID: {record_id}, 错误: {str(e)}")
        
        # 获取辅助数据库记录
        for db_type, session in self.secondary_sessions.items():
            try:
                result = session.execute(
                    text(f"SELECT * FROM {table_name} WHERE id = :id"),
                    {'id': record_id}
                ).fetchone()
                
                if result:
                    records[db_type] = dict(result._mapping)
                    
            except Exception as e:
                logger.warning(f"获取{db_type}记录失败 - 表: {table_name}, ID: {record_id}, 错误: {str(e)}")
        
        return records
    
    def _analyze_timestamp_conflicts(self, records: Dict[str, Dict], 
                                   table_name: str, record_id: int) -> Dict[str, Any]:
        """分析时间戳冲突情况"""
        analysis = {
            'has_conflict': False,
            'timestamps': {},
            'latest_timestamp': None,
            'latest_sources': [],
            'conflict_type': 'none'
        }
        
        # 提取所有updated_at时间戳
        for db_type, record in records.items():
            updated_at = record.get('updated_at')
            if updated_at:
                if isinstance(updated_at, str):
                    try:
                        updated_at = datetime.fromisoformat(updated_at.replace('T', ' '))
                    except ValueError:
                        logger.warning(f"无法解析时间戳: {updated_at}")
                        continue
                        
                analysis['timestamps'][db_type] = updated_at
        
        if len(analysis['timestamps']) <= 1:
            analysis['conflict_type'] = 'no_conflict'
            return analysis
        
        # 找到最新时间戳
        timestamps = analysis['timestamps']
        latest_time = max(timestamps.values())
        analysis['latest_timestamp'] = latest_time
        
        # 找到所有具有最新时间戳的数据库
        for db_type, timestamp in timestamps.items():
            if timestamp == latest_time:
                analysis['latest_sources'].append(db_type)
        
        # 判断冲突类型
        if len(analysis['latest_sources']) == 1:
            analysis['conflict_type'] = 'clear_winner'  # 有明确的最新记录
        else:
            analysis['conflict_type'] = 'timestamp_tie'  # 时间戳相同，需要SQLite优先策略
            analysis['has_conflict'] = True
        
        return analysis
    
    def _resolve_by_strategy(self, conflict_analysis: Dict[str, Any], 
                           records: Dict[str, Dict]) -> Dict[str, Any]:
        """根据策略解决冲突"""
        
        if conflict_analysis['conflict_type'] == 'no_conflict':
            # 无冲突，返回唯一记录
            db_type = list(records.keys())[0]
            return {
                'status': 'no_conflict',
                'final_data': records[db_type],
                'source_db': db_type,
                'resolution_reason': '无冲突'
            }
        
        elif conflict_analysis['conflict_type'] == 'clear_winner':
            # 有明确的最新记录
            source_db = conflict_analysis['latest_sources'][0]
            return {
                'status': 'resolved_by_timestamp',
                'final_data': records[source_db],
                'source_db': source_db,
                'resolution_reason': f'时间戳最新: {conflict_analysis["latest_timestamp"]}'
            }
        
        elif conflict_analysis['conflict_type'] == 'timestamp_tie':
            # 时间戳相同，应用SQLite优先策略
            if 'sqlite' in conflict_analysis['latest_sources']:
                return {
                    'status': 'resolved_by_sqlite_priority',
                    'final_data': records['sqlite'],
                    'source_db': 'sqlite',
                    'resolution_reason': 'SQLite优先策略（时间戳相同）'
                }
            else:
                # SQLite不在最新时间戳列表中，选择第一个
                source_db = conflict_analysis['latest_sources'][0]
                return {
                    'status': 'resolved_by_fallback',
                    'final_data': records[source_db],
                    'source_db': source_db,
                    'resolution_reason': f'SQLite非最新，选择{source_db}'
                }
        
        # 默认返回错误
        return {
            'status': 'unresolved',
            'final_data': None,
            'source_db': None,
            'resolution_reason': '无法解决冲突'
        }
    
    def _handle_no_conflict(self, records: Dict[str, Dict], 
                          table_name: str, record_id: int) -> Dict[str, Any]:
        """处理无冲突情况"""
        if not records:
            return {
                'status': 'not_found',
                'final_data': None,
                'source_db': None,
                'resolution_reason': '记录不存在'
            }
        
        # 只有一个记录，无冲突
        db_type = list(records.keys())[0]
        return {
            'status': 'single_source',
            'final_data': records[db_type],
            'source_db': db_type,
            'resolution_reason': '单一数据源'
        }
    
    def _log_conflict_resolution(self, table_name: str, record_id: int, 
                               conflict_analysis: Dict, resolution: Dict):
        """记录冲突解决日志"""
        log_entry = {
            'timestamp': datetime.utcnow(),
            'table_name': table_name,
            'record_id': record_id,
            'conflict_type': conflict_analysis['conflict_type'],
            'resolution_status': resolution['status'],
            'source_db': resolution['source_db'],
            'reason': resolution['resolution_reason']
        }
        
        self.conflict_log.append(log_entry)
        
        # 记录到日志
        if conflict_analysis['has_conflict']:
            logger.info(f"冲突解决: {table_name}#{record_id} -> {resolution['source_db']} "
                       f"({resolution['resolution_reason']})")
    
    def batch_resolve_conflicts(self, table_name: str, 
                              record_ids: List[int]) -> Dict[str, Any]:
        """批量解决冲突"""
        results = {
            'processed': 0,
            'resolved': 0,
            'errors': 0,
            'details': []
        }
        
        for record_id in record_ids:
            try:
                resolution = self.resolve_conflicts(table_name, record_id)
                results['details'].append({
                    'record_id': record_id,
                    'resolution': resolution
                })
                
                results['processed'] += 1
                if resolution['status'] not in ['error', 'unresolved']:
                    results['resolved'] += 1
                else:
                    results['errors'] += 1
                    
            except Exception as e:
                results['errors'] += 1
                results['details'].append({
                    'record_id': record_id,
                    'resolution': {
                        'status': 'error',
                        'error': str(e)
                    }
                })
        
        return results
    
    def get_conflict_summary(self) -> Dict[str, Any]:
        """获取冲突解决摘要"""
        if not self.conflict_log:
            return {'total_conflicts': 0, 'summary': 'No conflicts processed'}
        
        summary = {
            'total_conflicts': len(self.conflict_log),
            'resolution_types': {},
            'source_db_distribution': {},
            'table_distribution': {}
        }
        
        for log_entry in self.conflict_log:
            # 统计解决类型
            status = log_entry['resolution_status']
            summary['resolution_types'][status] = summary['resolution_types'].get(status, 0) + 1
            
            # 统计数据源分布
            source_db = log_entry['source_db']
            if source_db:
                summary['source_db_distribution'][source_db] = \
                    summary['source_db_distribution'].get(source_db, 0) + 1
            
            # 统计表分布
            table_name = log_entry['table_name']
            summary['table_distribution'][table_name] = \
                summary['table_distribution'].get(table_name, 0) + 1
        
        return summary
    
    def clear_conflict_log(self):
        """清空冲突日志"""
        self.conflict_log.clear()