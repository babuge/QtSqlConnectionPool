// =============================================================================
// Qt 5.14 压力测试 (stress_test.cpp)
// =============================================================================

#include "ConnectionPool.h"
#include <QCoreApplication>
#include <QThreadPool>
#include <QRunnable>
#include <QElapsedTimer>
#include <QDebug>
#include <QAtomicInt>

static QAtomicInt s_successCount(0);
static QAtomicInt s_failCount(0);
static const bool s_verbose = false;

class StressWorker : public QRunnable {
    int m_iterations;
    int m_delayMs;
public:
    StressWorker(int iterations, int delayMs) 
        : m_iterations(iterations), m_delayMs(delayMs) {}

    void run() override {
        if (s_verbose) {
            qInfo() << "worker start thread:" << quintptr(QThread::currentThreadId())
                    << "iterations:" << m_iterations;
        }
        for (int i = 0; i < m_iterations; ++i) {
            QElapsedTimer timer;
            timer.start();
            ConnectionGuard guard = ConnectionPool::instance().acquireConnection();
            if (!guard.isValid()) {
                s_failCount.fetchAndAddOrdered(1);
                if (s_verbose) {
                    PoolStatistics stats = ConnectionPool::instance().statistics();
                    qWarning() << "acquireConnection failed"
                               << "iter:" << i
                               << "thread:" << quintptr(QThread::currentThreadId())
                               << "active:" << stats.activeConnections.load()
                               << "idle:" << stats.idleConnections.load()
                               << "timeouts:" << stats.timeoutRequests.load()
                               << "failed:" << stats.failedRequests.load();
                }
                continue;
            }

            // 模拟数据库操作
            QSqlQuery query(guard.db());
            query.prepare("SELECT SLEEP(:delay), :seq as seq");
            query.bindValue(":delay", m_delayMs / 1000.0);
            query.bindValue(":seq", i);

            if (query.exec()) {
                s_successCount.fetchAndAddOrdered(1);
            } else {
                s_failCount.fetchAndAddOrdered(1);
                if (s_verbose) {
                    qWarning() << "query.exec failed"
                               << "iter:" << i
                               << "thread:" << quintptr(QThread::currentThreadId())
                               << query.lastError().text();
                }
            }

            if (s_verbose && timer.elapsed() > 5000) {
                qWarning() << "Slow query detected:" << timer.elapsed() << "ms";
            }
        }
        if (s_verbose) {
            qInfo() << "worker done thread:" << quintptr(QThread::currentThreadId());
        }
    }
};

void runStressTest(int threads, int iterationsPerThread, int queryDelayMs) {
    qInfo() << "=== Stress Test ===";
    qInfo() << "Threads:" << threads;
    qInfo() << "Iterations per thread:" << iterationsPerThread;
    qInfo() << "Query delay:" << queryDelayMs << "ms";
    qInfo() << "Total operations:" << threads * iterationsPerThread;

    QElapsedTimer totalTimer;
    totalTimer.start();

    QThreadPool pool;
    pool.setMaxThreadCount(threads);

    for (int i = 0; i < threads; ++i) {
        pool.start(new StressWorker(iterationsPerThread, queryDelayMs));
    }

    qInfo() << "done before";
    // 避免“看起来卡死”：每隔一段时间打印一次统计，直到全部结束或超时
    QElapsedTimer waitTimer;
    waitTimer.start();
    const int totalWaitMs = 60000;
    const int pollMs = 2000;
    while (!pool.waitForDone(pollMs)) {
        PoolStatistics stats = ConnectionPool::instance().statistics();
        qWarning() << "waiting..."
                   << "elapsed:" << waitTimer.elapsed() << "ms"
                   << "activeThreads:" << pool.activeThreadCount()
                   << "activeConn:" << stats.activeConnections.load()
                   << "idleConn:" << stats.idleConnections.load()
                   << "timeouts:" << stats.timeoutRequests.load()
                   << "failed:" << stats.failedRequests.load();
        if (waitTimer.elapsed() > totalWaitMs) {
            qWarning() << "waitForDone timeout after" << totalWaitMs << "ms";
            break;
        }
    }
    qInfo() << "done!";

    qint64 elapsed = totalTimer.elapsed();
    int totalOps = threads * iterationsPerThread;
    double opsPerSecond = totalOps * 1000.0 / elapsed;

    PoolStatistics stats = ConnectionPool::instance().statistics();

    qInfo() << "=== Results ===";
    qInfo() << "Total time:" << elapsed << "ms";
    qInfo() << "Success:" << s_successCount.load();
    qInfo() << "Failed:" << s_failCount.load();
    qInfo() << "Ops/sec:" << opsPerSecond;
    qInfo() << "Avg wait:" << stats.avgWaitTimeMs << "ms";
    qInfo() << "Max wait:" << stats.maxWaitTimeMs << "ms";
    qInfo() << "Connections created:" << stats.connectionsCreated.load();
    qInfo() << "Health check failures:" << stats.healthCheckFailures.load();
}

int main(int argc, char *argv[]) {
    QCoreApplication app(argc, argv);

    PoolConfig config;
    config.driver = "QMYSQL";
    config.host = "127.0.0.1";
    config.port = 3306;
    config.database = "test";
    config.user = "root";
    config.password = "123456";
    // Qt 的数据库连接不能跨线程复用；压测使用线程池时，让连接按线程按需创建更合理。
    config.minConnections = 0;
    config.maxConnections = 50;
    config.initialConnections = 0;
    config.maxWaitTime = 10000;
    config.maxConnectionLifeTime = 300000;
    config.idleTimeout = 60000;
    config.healthCheckInterval = 10000;
    // 维护线程在主线程运行；Qt SQL 连接有线程亲和性，跨线程做 idle health check 会触发警告并干扰压测。
    config.testWhileIdle = false;

    int type = 2;
    switch(type)
    {
    case 0: {

        ConnectionPool::instance().initialize(config);
        // 测试1: 轻量并发（连接充足）
        qInfo() << "测试1: 轻量并发（连接充足）";
        runStressTest(20, 50, 10);
        ConnectionPool::instance().shutdown();
    } break;
    case 1: {

        ConnectionPool::instance().initialize(config);
        // 测试2: 高并发（连接竞争）
        qInfo() << "测试2: 高并发（连接竞争）";
        // Qt 的 QSqlDatabase 不能跨线程复用：并发线程数应不超过 maxConnections，否则只能靠“销毁+重建”换线程，代价极高。
        runStressTest(qMin(100, config.maxConnections), 20, 50);
        ConnectionPool::instance().shutdown();
    }break;
    case 2: {

        ConnectionPool::instance().initialize(config);
        // 测试3: 长时间查询（连接池耗尽测试）
        qInfo() << "测试3: 长时间查询（连接池耗尽测试）";
        runStressTest(50, 10, 500);
        ConnectionPool::instance().shutdown();
    }break;

    }



    return 0;
}
