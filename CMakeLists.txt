cmake_minimum_required(VERSION 3.5)
project(QtConnectionPool VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_AUTOMOC ON)

# Qt 5.14 兼容
find_package(Qt5 5.14 REQUIRED COMPONENTS Core Sql)

add_library(connectionpool STATIC
    ConnectionPool.cpp
    ConnectionPool.h
)

target_link_libraries(connectionpool PUBLIC
    Qt5::Core
    Qt5::Sql
)

# 示例程序
add_executable(pool_example
    main.cpp
)

target_link_libraries(pool_example PRIVATE
    connectionpool
)

# 压力测试
add_executable(stress_test
    stress_test.cpp
)

target_link_libraries(stress_test PRIVATE
    connectionpool
)

# 复制配置文件到构建目录
configure_file(pool_config.json ${CMAKE_BINARY_DIR}/pool_config.json COPYONLY)
