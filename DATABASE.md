# BookNav 数据库架构说明

## 概述

BookNav 采用了**SQLite主数据库 + 多数据库同步**的新架构：

### 核心理念
- **SQLite** - 始终作为主数据库，确保应用的稳定性和简单性
- **MySQL/PostgreSQL** - 作为辅助数据库，实现数据同步备份
- **自动同步** - 所有数据操作首先在SQLite中执行，然后自动同步到配置的辅助数据库

### 架构优势
- ✅ **简单可靠** - SQLite确保应用始终可用，无需复杂的数据库配置
- ✅ **灵活扩展** - 可根据需要启用MySQL/PostgreSQL同步
- ✅ **数据安全** - 多数据库备份，降低数据丢失风险
- ✅ **平滑迁移** - 支持从单一数据库平滑过渡到多数据库架构

## 配置方式

### 新版数据库同步架构配置

#### 主数据库配置（必需）
```bash
# SQLite主数据库路径（默认：./data/app.db）
PRIMARY_DB_PATH=./data/app.db
```

#### 辅助数据库同步配置（可选）

##### MySQL同步
```bash
MYSQL_ENABLED=true
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_USER=root
MYSQL_PASSWORD=your_mysql_password
MYSQL_NAME=booknav
MYSQL_CHARSET=utf8mb4
```

##### PostgreSQL同步
```bash
POSTGRESQL_ENABLED=true
POSTGRESQL_HOST=localhost
POSTGRESQL_PORT=5432
POSTGRESQL_USER=postgres
POSTGRESQL_PASSWORD=your_postgres_password
POSTGRESQL_NAME=booknav
```

### SQLite数据库路径覆盖（可选）

#### DATABASE_URL配置

```bash
# 可选：使用DATABASE_URL覆盖默认SQLite路径（默认：./data/app.db）
DATABASE_URL=sqlite:///data/app.db

# 生产环境示例
DATABASE_URL=sqlite:///var/lib/booknav/app.db
```

## Docker 部署

### 默认部署（仅SQLite）
```bash
# 使用SQLite主数据库（默认存储在./data/app.db）
docker-compose up -d
```

### 启用MySQL同步
```bash
# 1. 修改环境变量
echo "MYSQL_ENABLED=true" >> .env
echo "MYSQL_HOST=mysql" >> .env
echo "MYSQL_USER=root" >> .env
echo "MYSQL_PASSWORD=your_password" >> .env
echo "MYSQL_NAME=booknav" >> .env

# 2. 使用MySQL配置启动
docker-compose -f docker-compose.mysql.yml up -d
```

### 启用PostgreSQL同步
```bash
# 1. 修改环境变量
echo "POSTGRESQL_ENABLED=true" >> .env
echo "POSTGRESQL_HOST=postgres" >> .env
echo "POSTGRESQL_USER=postgres" >> .env
echo "POSTGRESQL_PASSWORD=your_password" >> .env
echo "POSTGRESQL_NAME=booknav" >> .env

# 2. 使用PostgreSQL配置启动
docker-compose -f docker-compose.postgresql.yml up -d
```

## 数据库同步管理

### 管理界面
超级管理员可以通过管理后台的"数据管理"页面管理数据库同步：

1. **查看同步状态** - 检查同步是否启用、连接状态等
2. **测试连接** - 验证所有数据库连接是否正常
3. **全量同步** - 将SQLite中的所有数据同步到辅助数据库
4. **单表同步** - 同步指定表的数据

### API接口
```bash
# 获取同步状态
GET /admin/database-sync-status

# 测试数据库连接
POST /admin/database-test-connections

# 执行全量同步
POST /admin/database-sync-all

# 同步指定表
POST /admin/database-sync-table
Content-Type: application/json
{"table_name": "user"}
```

### 命令行工具
```bash
# 测试数据库同步功能
python test_database_sync.py

# 检查同步状态
python -c "from app.database_sync import sync_manager; print(sync_manager.get_sync_status())"
```

## 本地开发

### 安装数据库驱动
```bash
pip install -r requirements.txt
```

### 数据库初始化
```bash
# 初始化数据库（自动创建SQLite文件在./data/app.db）
python run.py

# 如果需要迁移支持
flask db init
flask db migrate -m "Initial migration"
flask db upgrade
```

## 数据库特性对比

| 特性 | SQLite | MySQL | PostgreSQL |
|------|--------|-------|------------|
| 部署复杂度 | 低 | 中 | 中 |
| 性能 | 小型应用优秀 | 高并发优秀 | 复杂查询优秀 |
| 并发能力 | 读并发好，写串行 | 高并发读写 | 高并发读写 |
| 存储限制 | 理论无限制 | TB级 | TB级 |
| 特殊功能 | 嵌入式 | 主从复制 | JSON支持，扩展性 |

## 迁移指南

### 配置迁移

#### 自动迁移（推荐）
1. **备份现有数据库**
```bash
cp app.db data/app.db.backup
```

2. **更新配置路径**
```bash
# 在.env中指定新的主数据库路径（可选，默认已经是./data/app.db）
PRIMARY_DB_PATH=./data/app.db

# 或使用DATABASE_URL覆盖
DATABASE_URL=sqlite:////data/app.db

# 如果需要启用同步，添加对应配置
MYSQL_ENABLED=true
MYSQL_HOST=localhost
# ... 其他MySQL配置
```

3. **重启应用**
```bash
# 新架构会自动识别现有SQLite数据库
python run.py
```

### 启用数据库同步

#### 添加MySQL同步
1. **准备MySQL数据库**
```sql
CREATE DATABASE booknav CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER 'booknav'@'localhost' IDENTIFIED BY 'password';
GRANT ALL PRIVILEGES ON booknav.* TO 'booknav'@'localhost';
FLUSH PRIVILEGES;
```

2. **配置环境变量**
```bash
MYSQL_ENABLED=true
MYSQL_HOST=localhost
MYSQL_USER=booknav
MYSQL_PASSWORD=password
MYSQL_NAME=booknav
```

3. **初始化同步**
```bash
# 重启应用，然后通过管理界面执行全量同步
访问 /admin/data-management，点击"同步所有数据"
```

#### 添加PostgreSQL同步
1. **准备PostgreSQL数据库**
```sql
CREATE DATABASE booknav;
CREATE USER booknav WITH PASSWORD 'password';
GRANT ALL PRIVILEGES ON DATABASE booknav TO booknav;
```

2. **配置环境变量**
```bash
POSTGRESQL_ENABLED=true
POSTGRESQL_HOST=localhost
POSTGRESQL_USER=booknav
POSTGRESQL_PASSWORD=password
POSTGRESQL_NAME=booknav
```

3. **初始化同步**
```bash
# 重启应用，然后通过管理界面执行全量同步
访问 /admin/data-management，点击"同步所有数据"
```

## 性能优化建议

### 新架构优化策略

#### SQLite主数据库优化
```sql
-- 启用WAL模式（写前日志）
PRAGMA journal_mode = WAL;

-- 设置同步模式
PRAGMA synchronous = NORMAL;

-- 设置缓存大小
PRAGMA cache_size = 10000;

-- 定期维护
VACUUM;
ANALYZE;
```

#### 同步性能优化
- **批量同步**: 在低峰期执行全量同步
- **增量同步**: 依赖自动事件触发的增量同步
- **连接池**: 合理配置辅助数据库连接池大小
- **监控同步队列**: 定期检查同步队列长度

### 辅助数据库优化

#### MySQL优化
- 启用InnoDB引擎
- 设置适当的innodb_buffer_pool_size
- 配置慢查询日志
- 使用UTF8MB4字符集
- 优化连接超时设置

#### PostgreSQL优化
- 调整shared_buffers（建议25%内存）
- 启用查询计划缓存
- 配置适当的work_mem
- 使用EXPLAIN分析查询性能
- 定期执行VACUUM和ANALYZE

## 故障排除

### 新架构常见问题

#### 1. 同步功能未启用
**症状**: 管理界面显示"数据库同步未启用"
**解决方案**:
```bash
# 检查辅助数据库配置
grep -E "(MYSQL_ENABLED|POSTGRESQL_ENABLED)" .env

# 确保至少有一个辅助数据库启用
MYSQL_ENABLED=true
# 或
POSTGRESQL_ENABLED=true
```

#### 2. 辅助数据库连接失败
**症状**: 连接测试显示错误
**解决方案**:
```bash
# 检查数据库服务状态
systemctl status mysql  # 或 postgresql

# 验证网络连接
telnet localhost 3306    # MySQL
telnet localhost 5432    # PostgreSQL

# 检查数据库用户权限
mysql -u booknav -p -e "SHOW GRANTS;"
```

#### 3. 同步队列积压
**症状**: 同步队列长度持续增长
**解决方案**:
```bash
# 检查同步状态
python -c "from app.database_sync import sync_manager; print(sync_manager.get_sync_status())"

# 手动触发同步处理
# 通过管理界面点击"同步所有数据"

# 重启应用清空队列
sudo systemctl restart booknav
```

### 传统问题

#### 4. 字符编码问题
**MySQL**: 确保使用utf8mb4字符集
**PostgreSQL**: 确保使用UTF8编码
**SQLite**: 默认UTF-8，通常无问题

#### 5. 权限问题
- 验证数据库用户权限
- 检查防火墙设置
- 确认数据库允许远程连接

### 调试工具

#### 开启详细日志
```python
import logging
logging.basicConfig(level=logging.DEBUG)
logging.getLogger('sqlalchemy.engine').setLevel(logging.INFO)
logging.getLogger('app.database_sync').setLevel(logging.DEBUG)
```

#### 测试同步功能
```bash
# 运行完整测试
python test_database_sync.py

# 检查数据库连接
curl -X POST http://localhost:5000/admin/database-test-connections \
  -H "Authorization: Bearer your_token"
```

#### 监控同步状态
```bash
# 创建监控脚本
cat > monitor_sync.py << 'EOF'
from app.database_sync import sync_manager
import time

while True:
    status = sync_manager.get_sync_status()
    print(f"同步状态: {status}")
    time.sleep(30)
EOF

python monitor_sync.py
```

## 最佳实践

### 新架构最佳实践

#### 1. 生产环境建议
- **主数据库**: 始终使用SQLite，确保应用稳定性
- **辅助同步**: 根据需要启用MySQL/PostgreSQL备份
- **监控策略**: 重点监控SQLite性能，辅助监控同步状态
- **备份策略**: SQLite文件定期备份 + 辅助数据库备份

#### 2. 同步策略
- **实时同步**: 依赖自动事件触发，确保数据一致性
- **定期全量同步**: 每日执行一次全量同步作为保险
- **监控同步队列**: 设置告警当队列长度超过阈值
- **故障恢复**: 准备从SQLite快速恢复的方案

#### 3. 开发环境建议
- **简化配置**: 开发环境仅使用SQLite主数据库
- **测试同步**: 在测试环境验证同步功能
- **数据一致性**: 确保开发和生产数据结构一致
- **迁移管理**: 使用Flask-Migrate管理数据库变更

#### 4. 安全和维护
- **文件权限**: 确保SQLite文件适当的读写权限
- **网络安全**: 辅助数据库使用安全连接
- **密码管理**: 使用环境变量管理敏感信息
- **定期维护**: 
  ```bash
  # SQLite维护
  sqlite3 app.db "VACUUM; ANALYZE;"
  
  # 检查同步状态
  python test_database_sync.py
  ```

### 架构选择建议

#### 小型部署 (< 1000用户)
```bash
# 仅使用SQLite主数据库
PRIMARY_DB_PATH=./data/app.db
# 不启用辅助数据库
```

#### 中型部署 (1000-10000用户)
```bash
# SQLite主数据库 + MySQL同步
PRIMARY_DB_PATH=./data/app.db
MYSQL_ENABLED=true
MYSQL_HOST=localhost
# ... MySQL配置
```

#### 大型部署 (> 10000用户)
```bash
# SQLite主数据库 + 双重同步
PRIMARY_DB_PATH=./data/app.db
MYSQL_ENABLED=true
POSTGRESQL_ENABLED=true
# ... 双数据库配置
```

### 性能监控建议

```bash
# 创建性能监控脚本
cat > performance_monitor.sh << 'EOF'
#!/bin/bash
echo "=== SQLite 数据库状态 ==="
sqlite3 app.db ".dbinfo"

echo "=== 同步队列状态 ==="
python -c "from app.database_sync import sync_manager; print(sync_manager.get_sync_status())"

echo "=== 连接测试 ==="
python -c "from app.database_sync import sync_manager; print(sync_manager.test_connections())"
EOF

chmod +x performance_monitor.sh
./performance_monitor.sh
```