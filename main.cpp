// =============================================================================
// Qt 5.14 使用示例 (main.cpp)
// =============================================================================

#include "ConnectionPool.h"
#include <QCoreApplication>
#include <QThreadPool>
#include <QRunnable>
#include <QDebug>
#include <QDateTime>

// ---------------------------------------------------------------------------
// 方式一：JSON 配置文件初始化
// ---------------------------------------------------------------------------
void initByJson() {
    ConnectionPool::instance().initialize("pool_config.json");
}

// ---------------------------------------------------------------------------
// 方式二：代码配置初始化
// ---------------------------------------------------------------------------
void initByCode() {
    PoolConfig config;
    config.driver = "QMYSQL";
    config.host = "127.0.0.1";
    config.port = 3306;
    config.database = "mydb";
    config.user = "root";
    config.password = "123456";
    config.charset = "utf8mb4";

    config.minConnections = 3;
    config.maxConnections = 20;
    config.initialConnections = 5;

    config.maxWaitTime = 15000;
    config.connectionTimeout = 30000;
    config.maxConnectionLifeTime = 3600000;
    config.idleTimeout = 600000;

    config.healthCheckInterval = 30000;
    config.healthCheckQuery = "SELECT 1";

    config.testOnBorrow = true;
    config.testOnReturn = false;
    config.testWhileIdle = true;

    ConnectionPool::instance().initialize(config);
}

// ---------------------------------------------------------------------------
// 方式三：RAII 自动管理连接（推荐）
// ---------------------------------------------------------------------------
void exampleRaii() {
    ConnectionGuard guard = ConnectionPool::instance().acquireConnection();
    if (!guard.isValid()) {
        qCritical() << "Failed to acquire connection";
        return;
    }

    QSqlQuery query(guard.db());
    query.prepare("SELECT id, name FROM users WHERE age > :age");
    query.bindValue(":age", 18);

    if (query.exec()) {
        while (query.next()) {
            int id = query.value(0).toInt();
            QString name = query.value(1).toString();
            qDebug() << "User:" << id << name;
        }
    }
    // guard 析构时自动归还连接
}

// ---------------------------------------------------------------------------
// 方式四：便捷执行函数（最简单）
// ---------------------------------------------------------------------------
void exampleSimple() {
    // 执行查询
    bool ok = ConnectionPool::instance().executeQuery(
        "SELECT * FROM users WHERE status = :status",
        {{"status", "active"}},
        [](QSqlQuery& query) {
            while (query.next()) {
                qDebug() << "User:" << query.value("name").toString();
            }
        }
    );

    // 查询单值
    QVariant count = ConnectionPool::instance().executeScalar(
        "SELECT COUNT(*) FROM users WHERE age > :age",
        {{"age", 18}}
    );
    qDebug() << "Count:" << count.toInt();

    // 使用便捷宏
    dbExecute("UPDATE users SET last_login = NOW() WHERE id = :id", {{"id", 42}});

    QVariant userName = dbScalar("SELECT name FROM users WHERE id = :id", {{"id", 42}});
}

// ---------------------------------------------------------------------------
// 方式五：多线程并发使用
// ---------------------------------------------------------------------------
class DatabaseWorker : public QRunnable {
public:
    void run() override {
        for (int i = 0; i < 100; ++i) {
            ConnectionGuard guard = ConnectionPool::instance().acquireConnection();
            if (!guard.isValid()) {
                qWarning() << "Worker failed to get connection";
                continue;
            }

            QSqlQuery query(guard.db());
            query.prepare("INSERT INTO logs (thread_id, seq) VALUES (:tid, :seq)");
            query.bindValue(":tid", QString::number(quintptr(QThread::currentThreadId()), 16));
            query.bindValue(":seq", i);

            if (!query.exec()) {
                qWarning() << "Insert failed:" << query.lastError().text();
            }

            // 自动归还
        }
    }
};

void exampleMultithreaded() {
    QThreadPool pool;
    pool.setMaxThreadCount(50);

    for (int i = 0; i < 100; ++i) {
        pool.start(new DatabaseWorker());
    }

    pool.waitForDone();
}

// ---------------------------------------------------------------------------
// 方式六：事务支持
// ---------------------------------------------------------------------------
void exampleTransaction() {
    ConnectionGuard guard = ConnectionPool::instance().acquireConnection();
    if (!guard.isValid()) return;

    QSqlDatabase db = guard.db();

    if (!db.transaction()) {
        qCritical() << "Failed to start transaction";
        return;
    }

    QSqlQuery query(db);
    bool ok = true;

    ok &= query.exec("UPDATE accounts SET balance = balance - 100 WHERE id = 1");
    ok &= query.exec("UPDATE accounts SET balance = balance + 100 WHERE id = 2");

    if (ok) {
        db.commit();
        qDebug() << "Transaction committed";
    } else {
        db.rollback();
        qWarning() << "Transaction rolled back:" << query.lastError().text();
    }
    // 注意：事务期间连接被独占，其他线程无法使用此连接
}

// ---------------------------------------------------------------------------
// 方式七：信号监听（监控池状态）
// ---------------------------------------------------------------------------
void exampleMonitoring() {
    ConnectionPool& pool = ConnectionPool::instance();

    QObject::connect(&pool, &ConnectionPool::poolExhausted, []() {
        qWarning() << "Pool exhausted! Consider increasing maxConnections";
    });

    QObject::connect(&pool, &ConnectionPool::healthCheckFailed, 
        [](const QString& name, const QString& error) {
            qWarning() << "Connection" << name << "failed health check:" << error;
        });

    QObject::connect(&pool, &ConnectionPool::statisticsUpdated, 
        [](const PoolStatistics& stats) {
            qDebug() << "Pool stats - Total:" << stats.totalConnections.load()
                     << "Active:" << stats.activeConnections.load()
                     << "Idle:" << stats.idleConnections.load()
                     << "Waiting:" << stats.waitingThreads.load();
        });
}

// ---------------------------------------------------------------------------
// 方式八：动态调整池大小
// ---------------------------------------------------------------------------
void exampleDynamicResize() {
    // 高峰期扩大
    ConnectionPool::instance().setMaxConnections(50);

    // 低峰期缩小
    ConnectionPool::instance().setMaxConnections(10);
    ConnectionPool::instance().setMinConnections(2);
}

// =============================================================================
// 完整 main 函数示例
// =============================================================================
int main(int argc, char *argv[]) {
    QCoreApplication app(argc, argv);

    // 1. 初始化连接池
    initByCode();

    // 2. 设置监控
    exampleMonitoring();

    // 3. 执行一些操作
    exampleSimple();
    exampleRaii();

    // 4. 多线程测试
    exampleMultithreaded();

    // 5. 查看统计
    PoolStatistics stats = ConnectionPool::instance().statistics();
    qDebug() << "=== Final Statistics ===";
    qDebug() << "Total requests:" << stats.totalRequests.load();
    qDebug() << "Failed requests:" << stats.failedRequests.load();
    qDebug() << "Timeout requests:" << stats.timeoutRequests.load();
    qDebug() << "Connections created:" << stats.connectionsCreated.load();
    qDebug() << "Connections destroyed:" << stats.connectionsDestroyed.load();
    qDebug() << "Health check failures:" << stats.healthCheckFailures.load();

    // 6. 关闭
    ConnectionPool::instance().shutdown();

    return 0;
}
