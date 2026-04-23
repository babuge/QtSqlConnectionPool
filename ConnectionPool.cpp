#include "ConnectionPool.h"
#include <QCoreApplication>
#include <QDateTime>

QMutex ConnectionPool::s_dbGlobalMutex;
QMutex ConnectionPool::s_dbOpenMutex;
QAtomicInt ConnectionPool::s_connectionCounter(0);

// =============================================================================
// ConnectionGuard 实现
// =============================================================================
ConnectionGuard::ConnectionGuard() : m_pool(nullptr), m_released(true) {}

ConnectionGuard::ConnectionGuard(ConnectionPool* pool, const QString& name)
    : m_pool(pool), m_name(name), m_released(false) {}

ConnectionGuard::ConnectionGuard(ConnectionGuard&& other)
    : m_pool(other.m_pool), m_name(other.m_name), m_released(other.m_released) {
    other.m_pool = nullptr;
    other.m_name.clear();
    other.m_released = true;
}

ConnectionGuard& ConnectionGuard::operator=(ConnectionGuard&& other) {
    if (this != &other) {
        release();
        m_pool = other.m_pool;
        m_name = other.m_name;
        m_released = other.m_released;
        other.m_pool = nullptr;
        other.m_name.clear();
        other.m_released = true;
    }
    return *this;
}

ConnectionGuard::~ConnectionGuard() {
    release();
}

bool ConnectionGuard::isValid() const {
    return !m_released && !m_name.isEmpty() && QSqlDatabase::contains(m_name);
}

QSqlDatabase ConnectionGuard::db() {
    if (m_released || m_name.isEmpty()) {
        return QSqlDatabase();
    }
    return QSqlDatabase::database(m_name);
}

QString ConnectionGuard::name() const {
    return m_name;
}

void ConnectionGuard::release() {
    if (!m_released && m_pool && !m_name.isEmpty()) {
        m_pool->releaseConnection(m_name);
        m_released = true;
    }
}

// =============================================================================
// PoolConfig 实现
// =============================================================================
PoolConfig::PoolConfig()
    : driver("QMYSQL"),
      host("127.0.0.1"),
      port(3306),
      charset("utf8mb4"),
      minConnections(2),
      maxConnections(20),
      initialConnections(5),
      maxWaitTime(10000),
      connectionTimeout(30000),
      maxConnectionLifeTime(3600000),
      idleTimeout(600000),
      healthCheckInterval(30000),
      healthCheckQuery("SELECT 1"),
      maxRetries(3),
      retryDelay(1000),
      testOnBorrow(true),
      testOnReturn(false),
      testWhileIdle(true) {}

PoolConfig PoolConfig::fromJson(const QString& jsonPath) {
    QFile file(jsonPath);
    if (!file.open(QIODevice::ReadOnly)) {
        qWarning() << "Cannot open config file:" << jsonPath;
        return PoolConfig();
    }
    QJsonDocument doc = QJsonDocument::fromJson(file.readAll());
    return fromJsonObject(doc.object().value("connectionPool").toObject());
}

PoolConfig PoolConfig::fromJsonObject(const QJsonObject& obj) {
    PoolConfig config;
    QJsonObject dbObj = obj.value("database").toObject();
    config.driver = dbObj.value("driver").toString("QMYSQL");
    config.host = dbObj.value("host").toString("127.0.0.1");
    config.port = dbObj.value("port").toInt(3306);
    config.database = dbObj.value("database").toString();
    config.user = dbObj.value("user").toString();
    config.password = dbObj.value("password").toString();
    config.charset = dbObj.value("charset").toString("utf8mb4");
    config.minConnections = obj.value("minConnections").toInt(2);
    config.maxConnections = obj.value("maxConnections").toInt(20);
    config.initialConnections = obj.value("initialConnections").toInt(5);
    config.maxWaitTime = obj.value("maxWaitTime").toInt(10000);
    config.connectionTimeout = obj.value("connectionTimeout").toInt(30000);
    config.maxConnectionLifeTime = obj.value("maxConnectionLifeTime").toInt(3600000);
    config.idleTimeout = obj.value("idleTimeout").toInt(600000);
    config.healthCheckInterval = obj.value("healthCheckInterval").toInt(30000);
    config.healthCheckQuery = obj.value("healthCheckQuery").toString("SELECT 1");
    config.maxRetries = obj.value("maxRetries").toInt(3);
    config.retryDelay = obj.value("retryDelay").toInt(1000);
    config.testOnBorrow = obj.value("testOnBorrow").toBool(true);
    config.testOnReturn = obj.value("testOnReturn").toBool(false);
    config.testWhileIdle = obj.value("testWhileIdle").toBool(true);
    return config;
}

QJsonObject PoolConfig::toJsonObject() const {
    QJsonObject obj;
    QJsonObject dbObj;
    dbObj["driver"] = driver;
    dbObj["host"] = host;
    dbObj["port"] = port;
    dbObj["database"] = database;
    dbObj["user"] = user;
    dbObj["password"] = password;
    dbObj["charset"] = charset;
    obj["database"] = dbObj;
    obj["minConnections"] = minConnections;
    obj["maxConnections"] = maxConnections;
    obj["initialConnections"] = initialConnections;
    obj["maxWaitTime"] = maxWaitTime;
    obj["connectionTimeout"] = connectionTimeout;
    obj["maxConnectionLifeTime"] = maxConnectionLifeTime;
    obj["idleTimeout"] = idleTimeout;
    obj["healthCheckInterval"] = healthCheckInterval;
    obj["healthCheckQuery"] = healthCheckQuery;
    obj["maxRetries"] = maxRetries;
    obj["retryDelay"] = retryDelay;
    obj["testOnBorrow"] = testOnBorrow;
    obj["testOnReturn"] = testOnReturn;
    obj["testWhileIdle"] = testWhileIdle;
    return obj;
}

// =============================================================================
// PoolStatistics 实现
// =============================================================================
PoolStatistics::PoolStatistics()
    : totalConnections(0),
      activeConnections(0),
      idleConnections(0),
      waitingThreads(0),
      totalRequests(0),
      failedRequests(0),
      timeoutRequests(0),
      healthCheckFailures(0),
      connectionsCreated(0),
      connectionsDestroyed(0),
      connectionsRecycled(0),
      avgWaitTimeMs(0),
      maxWaitTimeMs(0) {}

// =============================================================================
// ConnectionPool 实现
// =============================================================================
ConnectionPool& ConnectionPool::instance() {
    static ConnectionPool pool;
    return pool;
}

ConnectionPool::ConnectionPool(QObject* parent)
    : QObject(parent),
      m_connectionSemaphore(nullptr),
      m_maintenanceTimer(nullptr),
      m_initialized(false),
      m_shuttingDown(false) {}

ConnectionPool::~ConnectionPool() {
    shutdown();
}

void ConnectionPool::initialize(const PoolConfig& config) {
    QWriteLocker lock(&m_configLock);
    if (m_initialized) {
        qWarning() << "ConnectionPool already initialized, call shutdown() first";
        return;
    }
    m_config = config;
    m_shuttingDown = false;
    if (m_config.minConnections > m_config.maxConnections) {
        m_config.minConnections = m_config.maxConnections;
    }
    if (m_config.initialConnections < m_config.minConnections) {
        m_config.initialConnections = m_config.minConnections;
    }
    if (m_config.initialConnections > m_config.maxConnections) {
        m_config.initialConnections = m_config.maxConnections;
    }
    m_connectionSemaphore = new QSemaphore(m_config.maxConnections);
    lock.unlock();

    for (int i = 0; i < m_config.initialConnections; ++i) {
        QString name = createConnectionInternal();
        if (!name.isEmpty()) {
            QMutexLocker poolLock(&m_poolMutex);
            m_idleConnections.enqueue(name);
            m_stats.idleConnections.fetchAndAddOrdered(1);
        }
    }
    startMaintenanceTimer();
    m_initialized = true;
    qInfo() << "ConnectionPool initialized:" << m_config.initialConnections
            << "connections (min:" << m_config.minConnections
            << "max:" << m_config.maxConnections << ")";
}

void ConnectionPool::initialize(const QString& jsonConfigPath) {
    initialize(PoolConfig::fromJson(jsonConfigPath));
}

QString ConnectionPool::createConnectionInternal() {
    int counter = s_connectionCounter.fetchAndAddOrdered(1);
    QString name = QString("pool_%1_%2_%3")
        .arg(QCoreApplication::applicationPid())
        .arg(quintptr(QThread::currentThreadId()), 0, 16)
        .arg(counter);

    QSqlDatabase db;
    {
        // 只在 add/removeDatabase 期间做全局互斥；
        // db.open() 可能很慢，不能持有全局锁，否则多线程建连会被串行化，看起来像“卡住”。
        QMutexLocker dbLock(&s_dbGlobalMutex);
        if (QSqlDatabase::contains(name)) {
            QSqlDatabase::removeDatabase(name);
        }
        db = QSqlDatabase::addDatabase(m_config.driver, name);
    }
    if (!db.isValid()) {
        qCritical() << "Failed to create database driver:" << m_config.driver;
        return QString();
    }

    db.setHostName(m_config.host);
    db.setPort(m_config.port);
    db.setDatabaseName(m_config.database);
    db.setUserName(m_config.user);
    db.setPassword(m_config.password);
    db.setConnectOptions(QString("MYSQL_OPT_CONNECT_TIMEOUT=%1;MYSQL_OPT_READ_TIMEOUT=%2;MYSQL_OPT_WRITE_TIMEOUT=%2")
        .arg(m_config.connectionTimeout / 1000)
        .arg(m_config.connectionTimeout / 1000));

    bool opened = false;
    // 在 Windows + Qt QMYSQL 下，并发 db.open() 偶发不稳定：只串行化 open() 本身。
    // 任何 SQL（例如 SET NAMES）不要放在这把锁里，否则一旦卡住会把所有线程堵死。
    for (int retry = 0; retry <= m_config.maxRetries; ++retry) {
        if (retry > 0) {
            qWarning() << "Retrying connection attempt" << retry << "of" << m_config.maxRetries;
            QThread::msleep(m_config.retryDelay * retry);
        }
        qWarning() << "Opening database (" << name << ")"
                   << "thread:" << quintptr(QThread::currentThreadId())
                   << "attempt" << (retry + 1);
        {
            QMutexLocker openLock(&s_dbOpenMutex);
            opened = db.open();
        }
        if (!opened) {
            qWarning() << "Open database failed (" << name << ") attempt" << (retry + 1)
                       << ":" << db.lastError().text();
        } else {
            qWarning() << "Opened database (" << name << ")";
        }
        if (opened) break;
    }

    if (!opened) {
        qCritical() << "Failed to open database after" << m_config.maxRetries + 1
                    << "attempts:" << db.lastError().text();
        {
            QMutexLocker dbLock(&s_dbGlobalMutex);
            QSqlDatabase::removeDatabase(name);
        }
        return QString();
    }

    ConnectionMeta meta;
    meta.name = name;
    meta.createdAt = QDateTime::currentDateTime();
    meta.lastUsedAt = meta.createdAt;
    meta.lastCheckAt = meta.createdAt;
    meta.isHealthy = true;
    meta.ownerThreadId = QThread::currentThreadId();

    {
        QMutexLocker poolLock(&m_poolMutex);
        m_connectionMeta[name] = meta;
    }
    m_stats.totalConnections.fetchAndAddOrdered(1);
    m_stats.connectionsCreated.fetchAndAddOrdered(1);
    emit connectionCreated(name);
    return name;
}

ConnectionGuard ConnectionPool::acquireConnection() {
    ConnectionGuard guard;
    acquireConnection(guard, m_config.maxWaitTime);
    return guard;
}

bool ConnectionPool::acquireConnection(ConnectionGuard& guard, int timeoutMs) {
    if (!m_initialized) {
        qCritical() << "ConnectionPool not initialized";
        return false;
    }
    if (m_shuttingDown) {
        qWarning() << "ConnectionPool is shutting down";
        return false;
    }

    int waitTime = (timeoutMs < 0) ? m_config.maxWaitTime : timeoutMs;
    QElapsedTimer timer;
    timer.start();
    m_stats.totalRequests.fetchAndAddOrdered(1);

    if (!m_connectionSemaphore->tryAcquire(1, waitTime)) {
        m_stats.timeoutRequests.fetchAndAddOrdered(1);
        m_stats.failedRequests.fetchAndAddOrdered(1);
        emit poolExhausted();
        qWarning() << "Failed to acquire connection: pool exhausted (waited" << waitTime << "ms)";
        return false;
    }

    // Qt 的数据库连接不能跨线程使用。连接名虽是全局唯一，但连接对象只属于创建它的线程。
    // 因此这里仅借出“归属当前线程”的空闲连接；如果当前线程没有可用连接，则在当前线程新建。
    QString name;
    QString toRecycle;
    {
        QMutexLocker lock(&m_poolMutex);
        while (!m_shuttingDown) {
            // 先尝试在空闲队列里找一个属于当前线程的连接
            int n = m_idleConnections.size();
            for (int k = 0; k < n; ++k) {
                QString candidate = m_idleConnections.dequeue();
                ConnectionMeta meta = m_connectionMeta.value(candidate);
                if (meta.ownerThreadId == QThread::currentThreadId() && name.isEmpty()) {
                    name = candidate;
                    // 不再放回队列
                    continue;
                }
                m_idleConnections.enqueue(candidate);
            }

            if (!name.isEmpty()) {
                m_activeConnections.insert(name);
                m_stats.idleConnections.fetchAndAddOrdered(-1);
                m_stats.activeConnections.fetchAndAddOrdered(1);
                break;
            }

            // 当前线程没有空闲连接：优先回收一个“其它线程留下的 idle 连接”，避免连接总数不断增长。
            if (!m_idleConnections.isEmpty()) {
                toRecycle = m_idleConnections.dequeue();
                m_stats.idleConnections.fetchAndAddOrdered(-1);
            }
            break;
        }

        if (m_shuttingDown) {
            m_connectionSemaphore->release(1);
            return false;
        }
    }

    if (name.isEmpty() && !toRecycle.isEmpty()) {
        // 这个 idle 连接不能跨线程使用，直接销毁后在当前线程重建一个新的连接来复用“池容量”
        destroyConnection(toRecycle);
    }

    if (name.isEmpty()) {
        QString newName = createConnectionInternal();
        if (newName.isEmpty()) {
            m_connectionSemaphore->release(1);
            m_stats.failedRequests.fetchAndAddOrdered(1);
            return false;
        }
        QMutexLocker lock(&m_poolMutex);
        m_connectionMeta[newName].lastUsedAt = QDateTime::currentDateTime();
        m_activeConnections.insert(newName);
        m_stats.activeConnections.fetchAndAddOrdered(1);
        name = newName;
    }

    qint64 waitTimeMs = timer.elapsed();
    {
        QWriteLocker statsLock(&m_statsLock);
        m_stats.avgWaitTimeMs = (m_stats.avgWaitTimeMs + waitTimeMs) / 2;
        if (waitTimeMs > m_stats.maxWaitTimeMs) {
            m_stats.maxWaitTimeMs = waitTimeMs;
        }
    }
    if (m_config.testOnBorrow) {
        if (!validateAndPrepareConnection(name)) {
            qWarning() << "Connection" << name << "failed health check on borrow, recycling...";
            destroyConnection(name);
            QString newName = createConnectionInternal();
            if (!newName.isEmpty()) {
                QMutexLocker poolLock(&m_poolMutex);
                m_connectionMeta[newName].lastUsedAt = QDateTime::currentDateTime();
                m_activeConnections.insert(newName);
                m_stats.activeConnections.fetchAndAddOrdered(1);
                guard = ConnectionGuard(this, newName);
                return true;
            }
            m_connectionSemaphore->release(1);
            m_stats.activeConnections.fetchAndAddOrdered(-1);
            m_stats.failedRequests.fetchAndAddOrdered(1);
            return false;
        }
    }

    updateMeta(name, [](ConnectionMeta& meta) {
        meta.lastUsedAt = QDateTime::currentDateTime();
        meta.useCount++;
    });

    guard = ConnectionGuard(this, name);
    return true;
}

bool ConnectionPool::validateAndPrepareConnection(const QString& name) {
    if (!QSqlDatabase::contains(name)) return false;
    QSqlDatabase db = QSqlDatabase::database(name);
    if (!db.isValid() || !db.isOpen()) return false;

    QSqlQuery query(db);
    bool ok = query.exec(m_config.healthCheckQuery);
    if (!ok) {
        qWarning() << "Health check failed for" << name << ":" << query.lastError().text();
        m_stats.healthCheckFailures.fetchAndAddOrdered(1);
        emit healthCheckFailed(name, query.lastError().text());
    }
    return ok;
}

void ConnectionPool::releaseConnection(const QString& name) {
    if (name.isEmpty()) return;

    // 关键：不要在持有 m_poolMutex 时做 QSqlDatabase / QSqlQuery 操作（可能阻塞导致整个池“卡住”）
    {
        QMutexLocker lock(&m_poolMutex);
        if (!m_activeConnections.contains(name)) {
            qWarning() << "Attempted to release connection that is not active:" << name;
            return;
        }
        m_activeConnections.remove(name);
    }

    if (m_shuttingDown) {
        destroyConnection(name);
        m_connectionSemaphore->release(1);
        return;
    }

    const bool isValid = QSqlDatabase::contains(name) && QSqlDatabase::database(name).isOpen();
    if (!isValid || (m_config.testOnReturn && !validateAndPrepareConnection(name))) {
        destroyConnection(name);
        m_connectionSemaphore->release(1);
        ensureMinConnections();
        return;
    }

    ConnectionMeta meta = getMeta(name);
    if (isConnectionExpired(meta) || isConnectionIdleTooLong(meta)) {
        destroyConnection(name);
        m_connectionSemaphore->release(1);
        m_stats.connectionsRecycled.fetchAndAddOrdered(1);
        emit connectionRecycled(name);
        ensureMinConnections();
        return;
    }

    {
        QMutexLocker lock(&m_poolMutex);
        m_idleConnections.enqueue(name);
    }
    updateMeta(name, [](ConnectionMeta& meta) {
        meta.lastUsedAt = QDateTime::currentDateTime();
    });
    m_stats.activeConnections.fetchAndAddOrdered(-1);
    m_stats.idleConnections.fetchAndAddOrdered(1);
    m_connectionSemaphore->release(1);
    m_condition.wakeOne();
}

void ConnectionPool::releaseConnection(QSqlDatabase& db) {
    releaseConnection(db.connectionName());
}

bool ConnectionPool::healthCheck(const QString& name) {
    return validateAndPrepareConnection(name);
}

bool ConnectionPool::healthCheck(QSqlDatabase& db) {
    if (!db.isValid() || !db.isOpen()) return false;
    QSqlQuery query(db);
    return query.exec(m_config.healthCheckQuery);
}

bool ConnectionPool::isConnectionExpired(const ConnectionMeta& meta) const {
    return meta.createdAt.msecsTo(QDateTime::currentDateTime()) > m_config.maxConnectionLifeTime;
}

bool ConnectionPool::isConnectionIdleTooLong(const ConnectionMeta& meta) const {
    return meta.lastUsedAt.msecsTo(QDateTime::currentDateTime()) > m_config.idleTimeout;
}

void ConnectionPool::destroyConnection(const QString& name) {
    {
        QMutexLocker lock(&m_poolMutex);
        m_connectionMeta.remove(name);
    }
    {
        QMutexLocker dbLock(&s_dbGlobalMutex);
        if (QSqlDatabase::contains(name)) {
            QSqlDatabase db = QSqlDatabase::database(name);
            if (db.isOpen()) db.close();
            QSqlDatabase::removeDatabase(name);
        }
    }
    m_stats.totalConnections.fetchAndAddOrdered(-1);
    m_stats.connectionsDestroyed.fetchAndAddOrdered(1);
    emit connectionDestroyed(name);
}

void ConnectionPool::ensureMinConnections() {
    QMutexLocker lock(&m_poolMutex);
    int currentTotal = m_idleConnections.size() + m_activeConnections.size();
    int needed = m_config.minConnections - currentTotal;
    if (needed <= 0) return;
    lock.unlock();

    for (int i = 0; i < needed; ++i) {
        if (!m_connectionSemaphore->tryAcquire(1, 1000)) break;
        QString name = createConnectionInternal();
        if (!name.isEmpty()) {
            QMutexLocker poolLock(&m_poolMutex);
            m_idleConnections.enqueue(name);
            m_stats.idleConnections.fetchAndAddOrdered(1);
            m_condition.wakeOne();
        } else {
            m_connectionSemaphore->release(1);
            break;
        }
    }
}

void ConnectionPool::shrinkPoolIfNeeded() {
    QMutexLocker lock(&m_poolMutex);
    int currentTotal = m_idleConnections.size() + m_activeConnections.size();
    if (currentTotal <= m_config.minConnections) return;

    QList<QString> toRemove;
    QQueue<QString> newIdle;
    while (!m_idleConnections.isEmpty()) {
        QString name = m_idleConnections.dequeue();
        ConnectionMeta meta = getMeta(name);
        if (isConnectionExpired(meta) || isConnectionIdleTooLong(meta)) {
            toRemove.append(name);
        } else {
            newIdle.enqueue(name);
        }
    }
    m_idleConnections = newIdle;
    lock.unlock();

    for (const QString& name : toRemove) {
        destroyConnection(name);
        m_connectionSemaphore->release(1);
        m_stats.idleConnections.fetchAndAddOrdered(-1);
        m_stats.connectionsRecycled.fetchAndAddOrdered(1);
        emit connectionRecycled(name);
    }
}

void ConnectionPool::startMaintenanceTimer() {
    if (m_maintenanceTimer) return;
    m_maintenanceTimer = new QTimer(this);
    m_maintenanceTimer->setInterval(m_config.healthCheckInterval);
    connect(m_maintenanceTimer, &QTimer::timeout, this, &ConnectionPool::performMaintenance);
    m_maintenanceTimer->start();
}

void ConnectionPool::stopMaintenanceTimer() {
    if (m_maintenanceTimer) {
        m_maintenanceTimer->stop();
        delete m_maintenanceTimer;
        m_maintenanceTimer = nullptr;
    }
}

void ConnectionPool::performMaintenance() {
    if (m_shuttingDown) return;

    if (m_config.testWhileIdle) {
        // 不要在持有 m_poolMutex 时做 DB/Query 调用，避免卡住整个连接池
        QList<QString> idleSnapshot;
        {
            QMutexLocker lock(&m_poolMutex);
            for (const QString& n : m_idleConnections) idleSnapshot.append(n);
        }

        QList<QString> unhealthy;
        for (const QString& name : idleSnapshot) {
            // Qt SQL 连接有线程亲和性：只在“归属线程”里做 database()/query。
            // 维护定时器通常跑在初始化线程（例如主线程），因此这里必须跳过其它线程的连接。
            const ConnectionMeta meta = getMeta(name);
            if (meta.ownerThreadId != QThread::currentThreadId()) {
                continue;
            }
            if (!validateAndPrepareConnection(name)) {
                unhealthy.append(name);
            } else {
                updateMeta(name, [](ConnectionMeta& meta) {
                    meta.lastCheckAt = QDateTime::currentDateTime();
                });
            }
        }
        for (const QString& name : unhealthy) {
            QMutexLocker lock(&m_poolMutex);
            m_idleConnections.removeAll(name);
            m_stats.idleConnections.fetchAndAddOrdered(-1);
            lock.unlock();
            destroyConnection(name);
            m_connectionSemaphore->release(1);
            m_stats.healthCheckFailures.fetchAndAddOrdered(1);
            emit healthCheckFailed(name, "Maintenance check failed");
        }
        if (!unhealthy.isEmpty()) ensureMinConnections();
    }

    shrinkPoolIfNeeded();
    updateStatistics();
}

ConnectionMeta ConnectionPool::getMeta(const QString& name) const {
    QMutexLocker lock(&m_poolMutex);
    return m_connectionMeta.value(name);
}

void ConnectionPool::updateMeta(const QString& name, std::function<void(ConnectionMeta&)> updater) {
    QMutexLocker lock(&m_poolMutex);
    auto it = m_connectionMeta.find(name);
    if (it != m_connectionMeta.end()) updater(it.value());
}

void ConnectionPool::updateStatistics() {
    QMutexLocker lock(&m_poolMutex);
    m_stats.idleConnections.store(m_idleConnections.size());
    m_stats.activeConnections.store(m_activeConnections.size());
    lock.unlock();
    emit statisticsUpdated(m_stats);
}

PoolStatistics ConnectionPool::statistics() const {
    QReadLocker lock(&m_statsLock);
    return m_stats;
}

void ConnectionPool::setMaxConnections(int maxConn) {
    QWriteLocker lock(&m_configLock);
    int oldMax = m_config.maxConnections;
    m_config.maxConnections = maxConn;
    int diff = maxConn - oldMax;
    if (diff > 0) m_connectionSemaphore->release(diff);
}

void ConnectionPool::setMinConnections(int minConn) {
    QWriteLocker lock(&m_configLock);
    m_config.minConnections = minConn;
    lock.unlock();
    ensureMinConnections();
}

bool ConnectionPool::executeQuery(const QString& sql, std::function<void(QSqlQuery&)> processor) {
    return executeQuery(sql, QVariantMap(), processor);
}

bool ConnectionPool::executeQuery(const QString& sql, const QVariantMap& params, 
                                   std::function<void(QSqlQuery&)> processor) {
    ConnectionGuard guard = acquireConnection();
    if (!guard.isValid()) return false;

    QSqlQuery query(guard.db());
    query.prepare(sql);
    for (auto it = params.begin(); it != params.end(); ++it) {
        query.bindValue(":" + it.key(), it.value());
    }
    if (!query.exec()) {
        qWarning() << "Query failed:" << query.lastError().text();
        qWarning() << "SQL:" << sql;
        return false;
    }
    if (processor) processor(query);
    return true;
}

QVariant ConnectionPool::executeScalar(const QString& sql, const QVariantMap& params) {
    QVariant result;
    executeQuery(sql, params, [&result](QSqlQuery& query) {
        if (query.next()) result = query.value(0);
    });
    return result;
}

bool ConnectionPool::transaction() {
    ConnectionGuard guard = acquireConnection();
    if (!guard.isValid()) return false;
    return guard.db().transaction();
}

bool ConnectionPool::commit() {
    ConnectionGuard guard = acquireConnection();
    if (!guard.isValid()) return false;
    return guard.db().commit();
}

bool ConnectionPool::rollback() {
    ConnectionGuard guard = acquireConnection();
    if (!guard.isValid()) return false;
    return guard.db().rollback();
}

void ConnectionPool::shutdown() {
    if (m_shuttingDown) return;
    m_shuttingDown = true;
    stopMaintenanceTimer();
    m_condition.wakeAll();

    QElapsedTimer timer;
    timer.start();
    while (timer.elapsed() < 30000) {
        {
            QMutexLocker lock(&m_poolMutex);
            if (m_activeConnections.isEmpty()) break;
        }
        QThread::msleep(100);
    }

    struct NameAndOwner {
        QString name;
        Qt::HANDLE owner;
    };
    QList<NameAndOwner> allConnections;
    {
        QMutexLocker lock(&m_poolMutex);
        while (!m_idleConnections.isEmpty()) {
            const QString n = m_idleConnections.dequeue();
            allConnections.append({n, m_connectionMeta.value(n).ownerThreadId});
        }
        for (const QString& n : m_activeConnections) {
            allConnections.append({n, m_connectionMeta.value(n).ownerThreadId});
        }
        m_activeConnections.clear();
        m_connectionMeta.clear();
    }
    const Qt::HANDLE currentTid = QThread::currentThreadId();
    for (const auto& item : allConnections) {
        // Qt SQL 连接有线程亲和性：不要在 shutdown 的调用线程里销毁其它线程创建的连接，
        // 否则会触发 "requested database does not belong to the calling thread."。
        // 这些连接会在其线程内下一次归还/回收时被正常销毁；此处仅清理池内引用以完成 shutdown。
        if (item.owner == currentTid) {
            destroyConnection(item.name);
        }
    }

    if (m_connectionSemaphore) {
        delete m_connectionSemaphore;
        m_connectionSemaphore = nullptr;
    }
    m_initialized = false;
    qInfo() << "ConnectionPool shutdown complete";
}

void ConnectionPool::purgePool() {
    QSet<QString> toPurge;
    {
        QMutexLocker lock(&m_poolMutex);
        while (!m_idleConnections.isEmpty()) {
            toPurge.insert(m_idleConnections.dequeue());
        }
    }
    for (const QString& name : toPurge) {
        destroyConnection(name);
        m_connectionSemaphore->release(1);
    }
    ensureMinConnections();
}

bool ConnectionPool::isInitialized() const {
    return m_initialized;
}

PoolConfig ConnectionPool::config() const {
    QReadLocker lock(&m_configLock);
    return m_config;
}
