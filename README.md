# Qt 5.15.2 生产级数据库连接池

基于 Qt 5.15.2 QSqlDatabase 的高性能、线程安全的数据库连接池实现。

## 兼容性

- **Qt 版本**: Qt 5.15.2+ (向后兼容 Qt 5.12+)
- **C++ 标准**: C++11
- **编译器**: GCC 7+, MSVC 2017+, Clang 6+

## 特性

- **线程模型**: `QThreadStorage` 每线程缓存连接（符合 Qt SQL 线程亲和性）
- **连接上限**: `QSemaphore` 限制全局最大连接数（`maxConnections`）
- **连接生命周期**: 自动回收过期/空闲连接，防止连接泄漏
- **健康检查**: 借出(testOnBorrow) / 归还(testOnReturn) / 空闲(testWhileIdle) 三阶段检查
- **动态扩容**: 运行时调整 min/max 连接数
- **超时控制**: 获取连接支持超时等待，防止永久阻塞
- **统计监控**: 完整性能指标 + Qt 信号通知
- **RAII 包装**: ConnectionGuard 自动归还，支持移动语义
- **重试机制**: 连接失败自动重试，指数退避
- **信号量限流**: QSemaphore 控制最大并发连接数

## 快速开始

### 1. 配置

创建 `pool_config.json`:

```json
{
  "connectionPool": {
    "database": {
      "driver": "QMYSQL",
      "host": "127.0.0.1",
      "port": 3306,
      "database": "myapp",
      "user": "root",
      "password": "password"
    },
    "minConnections": 3,
    "maxConnections": 20,
    "initialConnections": 5
  }
}
```

### 2. 初始化

```cpp
#include "ConnectionPool.h"

// JSON 配置
ConnectionPool::instance().initialize("pool_config.json");

// 或代码配置
PoolConfig config;
config.host = "127.0.0.1";
config.database = "mydb";
// ...
ConnectionPool::instance().initialize(config);
```

### 3. 使用连接

```cpp
// RAII 自动管理（推荐）
{
    ConnectionGuard guard = ConnectionPool::instance().acquireConnection();
    QSqlQuery query(guard.db());
    query.exec("SELECT * FROM users");
    // 自动归还
}

// 便捷执行
ConnectionPool::instance().executeQuery(
    "SELECT * FROM users WHERE id = :id",
    {{"id", 42}},
    [](QSqlQuery& q) { while(q.next()) { ... } }
);
```

### 4. 关闭

```cpp
ConnectionPool::instance().shutdown();
```

## API 参考

### ConnectionPool

| 方法 | 说明 |
|------|------|
| `initialize(config)` | 初始化连接池 |
| `acquireConnection()` | 获取连接（RAII） |
| `releaseConnection(name)` | 归还连接 |
| `executeQuery(sql, params, callback)` | 便捷查询 |
| `executeScalar(sql, params)` | 查询单值 |
| `transaction/commit/rollback()` | 事务支持 |
| `shutdown()` | 优雅关闭 |
| `statistics()` | 获取统计 |

### PoolConfig

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `minConnections` | 2 | 最小连接数 |
| `maxConnections` | 20 | 最大连接数 |
| `maxWaitTime` | 10000 | 获取超时(ms) |
| `maxConnectionLifeTime` | 3600000 | 连接最大存活(ms) |
| `idleTimeout` | 600000 | 空闲超时(ms) |
| `healthCheckInterval` | 30000 | 健康检查间隔(ms) |
| `testOnBorrow` | true | 借出时检查 |
| `testOnReturn` | false | 归还时检查 |
| `testWhileIdle` | true | 空闲时检查 |
| `cleanupOnThreadExit` | true | 线程退出时自动清理该线程连接 |

## 构建

```bash
mkdir build && cd build
cmake .. -DCMAKE_PREFIX_PATH=/path/to/qt5.15.2
make -j$(nproc)
./pool_example
```

## 注意事项

1. **线程亲和性**: `QSqlDatabase` 连接不能跨线程使用；本连接池使用 `QThreadStorage` 做“每线程连接缓存”。
2. **压测建议**: 线程数尽量不超过 `maxConnections`；超过时新线程首次建连会阻塞/超时（不会跨线程挪用连接）。
3. **事务管理**: 事务期间连接被独占，应尽快提交/回滚。
4. **连接泄漏**: 推荐使用 `ConnectionGuard`（或确保手动 `releaseConnection(name)`）。
5. **MySQL 超时**: 保证 `maxConnectionLifeTime` < MySQL `wait_timeout`。

## 许可证

MIT
