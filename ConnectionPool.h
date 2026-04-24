#ifndef CONNECTIONPOOL_H
#define CONNECTIONPOOL_H

#include <QObject>
#include <QSqlDatabase>
#include <QSqlQuery>
#include <QSqlError>
#include <QMutex>
#include <QWaitCondition>
#include <QQueue>
#include <QMap>
#include <QSet>
#include <QThread>
#include <QTimer>
#include <QDateTime>
#include <QAtomicInt>
#include <QReadWriteLock>
#include <QJsonObject>
#include <QJsonDocument>
#include <QJsonValue>
#include <QFile>
#include <QDebug>
#include <QElapsedTimer>
#include <QSemaphore>
#include <QThreadStorage>
#include <QVariantMap>
#include <functional>

// =============================================================================
// 连接元数据
// =============================================================================
struct ConnectionMeta {
    QString name;
    QDateTime createdAt;
    QDateTime lastUsedAt;
    QDateTime lastCheckAt;
    int useCount;
    bool isHealthy;
    Qt::HANDLE ownerThreadId;

    ConnectionMeta() : useCount(0), isHealthy(true), ownerThreadId(nullptr) {}
};

// =============================================================================
// 前向声明
// =============================================================================
class ConnectionPool;

// =============================================================================
// RAII 连接守卫
// =============================================================================
class ConnectionGuard {
    Q_DISABLE_COPY(ConnectionGuard)
public:
    ConnectionGuard();
    explicit ConnectionGuard(ConnectionPool* pool, const QString& name);
    ConnectionGuard(ConnectionGuard&& other);
    ConnectionGuard& operator=(ConnectionGuard&& other);
    ~ConnectionGuard();

    bool isValid() const;
    QSqlDatabase db();
    QString name() const;
    void release();

private:
    ConnectionPool* m_pool;
    QString m_name;
    bool m_released;
};

// =============================================================================
// 连接池配置
// =============================================================================
struct PoolConfig {
    QString driver;
    QString host;
    int port;
    QString database;
    QString user;
    QString password;
    QString charset;

    int minConnections;
    int maxConnections;
    int initialConnections;

    int maxWaitTime;
    int connectionTimeout;

    int maxConnectionLifeTime;
    int idleTimeout;

    int healthCheckInterval;
    QString healthCheckQuery;

    int maxRetries;
    int retryDelay;

    bool testOnBorrow;
    bool testOnReturn;
    bool testWhileIdle;
    // 线程退出时自动清理该线程的连接（更符合 Qt SQL 线程亲和性）
    bool cleanupOnThreadExit;

    PoolConfig();

    static PoolConfig fromJson(const QString& jsonPath);
    static PoolConfig fromJsonObject(const QJsonObject& obj);
    QJsonObject toJsonObject() const;
};

// =============================================================================
// 统计信息
// =============================================================================
struct PoolStatistics {
    QAtomicInt totalConnections;
    QAtomicInt activeConnections;
    QAtomicInt idleConnections;
    QAtomicInt waitingThreads;
    QAtomicInt totalRequests;
    QAtomicInt failedRequests;
    QAtomicInt timeoutRequests;
    QAtomicInt healthCheckFailures;
    QAtomicInt connectionsCreated;
    QAtomicInt connectionsDestroyed;
    QAtomicInt connectionsRecycled;

    qint64 avgWaitTimeMs;
    qint64 maxWaitTimeMs;

    PoolStatistics();
};

// =============================================================================
// 生产级连接池 (Qt 5.14 兼容)
// =============================================================================
class ConnectionPool : public QObject {
    Q_OBJECT
public:
    static ConnectionPool& instance();

    void initialize(const PoolConfig& config);
    void initialize(const QString& jsonConfigPath);

    ConnectionGuard acquireConnection();
    bool acquireConnection(ConnectionGuard& guard, int timeoutMs = -1);

    void releaseConnection(const QString& name);
    void releaseConnection(QSqlDatabase& db);

    bool executeQuery(const QString& sql, std::function<void(QSqlQuery&)> processor = nullptr);
    bool executeQuery(const QString& sql, const QVariantMap& params, 
                      std::function<void(QSqlQuery&)> processor = nullptr);
    QVariant executeScalar(const QString& sql, const QVariantMap& params = QVariantMap());

    bool transaction();
    bool commit();
    bool rollback();

    void shutdown();
    bool isInitialized() const;
    PoolStatistics statistics() const;
    PoolConfig config() const;

    void setMaxConnections(int maxConn);
    void setMinConnections(int minConn);

    bool healthCheck(const QString& name);
    bool healthCheck(QSqlDatabase& db);

    void purgePool();

signals:
    void connectionCreated(const QString& name);
    void connectionDestroyed(const QString& name);
    void connectionRecycled(const QString& name);
    void healthCheckFailed(const QString& name, const QString& error);
    void poolExhausted();
    void statisticsUpdated(const PoolStatistics& stats);

private:
    explicit ConnectionPool(QObject* parent = nullptr);
    ~ConnectionPool();
    ConnectionPool(const ConnectionPool&) = delete;
    ConnectionPool& operator=(const ConnectionPool&) = delete;

    QString createConnectionInternal();
    bool validateAndPrepareConnection(const QString& name);
    bool isConnectionExpired(const ConnectionMeta& meta) const;
    bool isConnectionIdleTooLong(const ConnectionMeta& meta) const;
    void destroyConnection(const QString& name);
    void ensureMinConnections();
    void shrinkPoolIfNeeded();

    void startMaintenanceTimer();
    void stopMaintenanceTimer();
    void performMaintenance();

    ConnectionMeta getMeta(const QString& name) const;
    void updateMeta(const QString& name, std::function<void(ConnectionMeta&)> updater);
    void updateStatistics();

    struct ThreadLocalState {
        QString name;
        bool inUse = false;           // 同一线程内禁止并发借出
        bool holdsSemaphore = false;  // 该线程是否占用了一个 maxConnections 配额
        bool exitHookInstalled = false;
    };
    ThreadLocalState* tls();
    void cleanupCurrentThreadConnection(bool releaseSemaphore);

    mutable QReadWriteLock m_configLock;
    PoolConfig m_config;

    mutable QMutex m_poolMutex;
    QMap<QString, ConnectionMeta> m_connectionMeta;

    mutable QReadWriteLock m_statsLock;
    PoolStatistics m_stats;

    QSemaphore* m_connectionSemaphore;
    QTimer* m_maintenanceTimer;

    bool m_initialized;
    bool m_shuttingDown;

    QThreadStorage<ThreadLocalState*> m_tls;

    static QMutex s_dbGlobalMutex;
    // MySQL 客户端库在 Windows 上并发初始化/建连偶发不稳定时，用于串行化 open()
    static QMutex s_dbOpenMutex;
    static QAtomicInt s_connectionCounter;

    friend class ConnectionGuard;
};

// =============================================================================
// 便捷函数
// =============================================================================
#define POOL ConnectionPool::instance()

inline bool dbExecute(const QString& sql, const QVariantMap& params = QVariantMap(),
                      std::function<void(QSqlQuery&)> processor = nullptr) {
    return ConnectionPool::instance().executeQuery(sql, params, processor);
}

inline QVariant dbScalar(const QString& sql, const QVariantMap& params = QVariantMap()) {
    return ConnectionPool::instance().executeScalar(sql, params);
}

#endif // CONNECTIONPOOL_H
