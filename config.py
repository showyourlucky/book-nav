import os
from dotenv import load_dotenv
from datetime import datetime, timedelta
import urllib.parse

basedir = os.path.abspath(os.path.dirname(__file__))
load_dotenv(os.path.join(basedir, '.env'))

class Config:
    SECRET_KEY = os.environ.get('SECRET_KEY') or 'you-will-never-guess'
    
    # 数据库配置 - SQLite为主数据库，支持多数据库同步
    @staticmethod
    def get_primary_database_uri():
        """
        获取主数据库URI - 始终使用SQLite作为主数据库
        """
        db_path = os.environ.get('PRIMARY_DB_PATH', os.path.join(basedir, 'data', 'app.db'))
        return f'sqlite:///{db_path}'
    
    @staticmethod
    def get_secondary_database_uris():
        """
        获取辅助数据库URI列表 - 用于同步操作
        支持 mysql, postgresql
        """
        secondary_uris = []
        
        # 检查是否配置了MySQL
        if os.environ.get('MYSQL_ENABLED', 'false').lower() == 'true':
            user = os.environ.get('MYSQL_USER', 'root')
            password = os.environ.get('MYSQL_PASSWORD', '')
            host = os.environ.get('MYSQL_HOST', 'localhost')
            port = os.environ.get('MYSQL_PORT', '3306')
            database = os.environ.get('MYSQL_NAME', 'booknav')
            charset = os.environ.get('MYSQL_CHARSET', 'utf8mb4')
            
            # URL编码密码以处理特殊字符
            password_encoded = urllib.parse.quote_plus(password) if password else ''
            password_part = f':{password_encoded}' if password else ''
            
            mysql_uri = f'mysql+pymysql://{user}{password_part}@{host}:{port}/{database}?charset={charset}'
            secondary_uris.append(('mysql', mysql_uri))
        
        # 检查是否配置了PostgreSQL
        if os.environ.get('POSTGRESQL_ENABLED', 'false').lower() == 'true':
            user = os.environ.get('POSTGRESQL_USER', 'postgres')
            password = os.environ.get('POSTGRESQL_PASSWORD', '')
            host = os.environ.get('POSTGRESQL_HOST', 'localhost')
            port = os.environ.get('POSTGRESQL_PORT', '5432')
            database = os.environ.get('POSTGRESQL_NAME', 'booknav')
            
            # URL编码密码以处理特殊字符
            password_encoded = urllib.parse.quote_plus(password) if password else ''
            password_part = f':{password_encoded}' if password else ''
            
            postgresql_uri = f'postgresql+psycopg2://{user}{password_part}@{host}:{port}/{database}'
            secondary_uris.append(('postgresql', postgresql_uri))
        
        return secondary_uris
    
    @staticmethod
    def get_database_uri():
        """
        保持向后兼容性的数据库URI获取方法
        现在始终返回SQLite主数据库URI
        支持DATABASE_URL环境变量覆盖
        """
        # 优先使用DATABASE_URL环境变量
        database_url = os.environ.get('DATABASE_URL')
        if database_url:
            return database_url
        
        # 否则使用PRIMARY_DB_PATH，默认为data/app.db
        db_path = os.environ.get('PRIMARY_DB_PATH', os.path.join(basedir, 'data', 'app.db'))
        return f'sqlite:///{db_path}'
    
    # 设置默认数据库URI
    @property 
    def database_uri(self):
        return self.get_database_uri()
    
    SQLALCHEMY_DATABASE_URI = get_database_uri()
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    
    @staticmethod
    def get_engine_options():
        """
        获取主数据库（SQLite）的引擎选项
        """
        return {
            'connect_args': {
                'check_same_thread': False  # 允许SQLite在多线程中使用
            }
        }
    
    SQLALCHEMY_ENGINE_OPTIONS = get_engine_options()
    
    ADMIN_USERNAME = os.environ.get('ADMIN_USERNAME') or 'admin'
    ADMIN_EMAIL = os.environ.get('ADMIN_EMAIL') or 'admin@example.com'
    ADMIN_PASSWORD = os.environ.get('ADMIN_PASSWORD') or 'admin123'
    INVITATION_CODE_LENGTH = 8
    
    # 设置 session 有效期为 30 天
    PERMANENT_SESSION_LIFETIME = timedelta(days=30)
    
    # CSRF令牌配置
    WTF_CSRF_TIME_LIMIT = 24 * 60 * 60  # CSRF令牌有效期24小时（秒）
    WTF_CSRF_SSL_STRICT = False  # 不强制要求HTTPS
    
    # =====================================================
    # 数据库启动同步配置
    # =====================================================
    
    # 同步功能总开关
    SYNC_ENABLED = os.environ.get('SYNC_ENABLED', 'true').lower() == 'true'
    
    # 启动同步配置（完整同步模式）
    STARTUP_SYNC_ENABLED = os.environ.get('STARTUP_SYNC_ENABLED', 'true').lower() == 'true'
    STARTUP_SYNC_TIMEOUT = int(os.environ.get('STARTUP_SYNC_TIMEOUT', '300'))
    STARTUP_SYNC_MODE = os.environ.get('STARTUP_SYNC_MODE', 'complete')  # complete|quick|skip
    
    # 时间戳冲突解决（时间戳优先策略）
    TIMESTAMP_CONFLICT_RESOLUTION = os.environ.get('TIMESTAMP_CONFLICT_RESOLUTION', 'latest')  # latest|primary_db|manual
    TIMESTAMP_PRECISION = os.environ.get('TIMESTAMP_PRECISION', 'microseconds')  # seconds|microseconds
    TIMESTAMP_GRACE_PERIOD = int(os.environ.get('TIMESTAMP_GRACE_PERIOD', '1'))  # 时间戳容差（秒）
    
    # 大数据量异步处理（后台异步策略）
    ASYNC_SYNC_ENABLED = os.environ.get('ASYNC_SYNC_ENABLED', 'true').lower() == 'true'
    SYNC_DATA_THRESHOLD = int(os.environ.get('SYNC_DATA_THRESHOLD', '10000'))  # 大数据量阈值
    ASYNC_SYNC_WORKERS = int(os.environ.get('ASYNC_SYNC_WORKERS', '3'))  # 异步工作器数量
    ASYNC_SYNC_BATCH_SIZE = int(os.environ.get('ASYNC_SYNC_BATCH_SIZE', '1000'))  # 批处理大小
    ASYNC_SYNC_MAX_MEMORY = int(os.environ.get('ASYNC_SYNC_MAX_MEMORY', '512'))  # 最大内存使用（MB）
    
    # 同步监控和状态
    SYNC_STATUS_API_ENABLED = os.environ.get('SYNC_STATUS_API_ENABLED', 'true').lower() == 'true'
    SYNC_PROGRESS_REPORTING = os.environ.get('SYNC_PROGRESS_REPORTING', 'true').lower() == 'true'
    SYNC_LOG_LEVEL = os.environ.get('SYNC_LOG_LEVEL', 'INFO')  # DEBUG|INFO|WARNING|ERROR
    SYNC_METRICS_ENABLED = os.environ.get('SYNC_METRICS_ENABLED', 'false').lower() == 'true'  # 可选的性能指标收集
    
    # 错误处理和重试
    SYNC_RETRY_ATTEMPTS = int(os.environ.get('SYNC_RETRY_ATTEMPTS', '3'))  # 同步重试次数
    SYNC_RETRY_DELAY = int(os.environ.get('SYNC_RETRY_DELAY', '5'))  # 重试间隔（秒）
    SYNC_FAILURE_MODE = os.environ.get('SYNC_FAILURE_MODE', 'graceful')  # graceful|strict|ignore 