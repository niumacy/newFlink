---
title: "缓存状态后端 - 项目架构"
weight: 20
type: docs
aliases:
  - /ops/state/state_backends_cached.html
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 缓存状态后端 - 项目架构

本文档描述了**缓存状态后端**项目的架构，该项目通过多级缓存机制扩展了 Apache Flink 的状态管理功能，以提升状态访问性能。

## 1. 项目概述

这是一个基于 **Apache Flink 1.16-SNAPSHOT** 的状态后端扩展项目，在原生 Flink 状态后端的基础上增加了高级缓存功能。核心模块位于 `flink-state-backends` 目录。

```
flink_statebackend_cached/
├── flink-state-backends/              # 核心状态后端模块目录
│   ├── flink-statebackend-cached/     # ★ 核心：L1/L2缓存状态后端
│   ├── flink-statebackend-cached-plus/# ★ 核心：增强版缓存实现
│   ├── flink-statebackend-cachekit/   # ★ 核心：缓存框架抽象层
│   ├── flink-statebackend-rocksdb/    # RocksDB状态后端
│   ├── flink-statebackend-changelog/  # Changelog状态后端
│   ├── flink-statebackend-heap-spillable/ # 堆内存可溢出状态后端
│   └── flink-statebackend-common/    # 公共工具类
├── flink-runtime/                     # Flink运行时核心
├── flink-core/                        # Flink核心API
└── docs/                              # 文档
```

---

## 2. 核心模块详解

### 2.1 flink-statebackend-cached - L1/L2缓存状态后端（核心创新模块）

这是项目的核心创新模块，实现了一个**两层缓存架构**来加速 RocksDB 状态访问。

#### 主要组件

| 文件 | 功能描述 |
|------|----------|
| `CachingStateBackend.java` | 包装其他状态后端（如 RocksDB），提供 L1/L2 缓存层 |
| `CachingKeyedStateBackend.java` | 带缓存的有键状态后端，封装底层 RocksDB |
| `CachingStateBackendFactory.java` | 工厂类，用于创建和配置缓存后端 |
| `CachingInternalValueState.java` | 带缓存的 ValueState 实现 |
| `CachingInternalMapState.java` | 带缓存的 MapState 实现 |
| `CachingInternalListState.java` | 带缓存的 ListState 实现 |
| `CachingInternalAggregatingState.java` | 带缓存的 AggregatingState 实现 |

#### 缓存策略实现

| 文件 | 功能描述 |
|------|----------|
| `TinyLFUMap.java` | **W-TinyLFU** 缓存淘汰算法实现，结合小窗口缓存+大主缓存 |
| `LRUMap.java` | LRU（最近最少使用）缓存淘汰策略 |
| `NoOpCachePolicy.java` | 空操作缓存策略（禁用缓存） |
| `CachePolicy.java` | 缓存策略接口定义 |

#### 缓存优化组件

| 文件 | 功能描述 |
|------|----------|
| `PrimitivePresenceCache.java` | 原始类型存在性缓存（优化 key 存在检查） |
| `OffHeapKVStore.java` | 堆外内存键值存储 |
| `ManagedPagePool.java` | 堆外内存页面池管理 |
| `CacheEntry.java` | 缓存条目封装（含值和元数据） |

#### 核心特性

1. **L1 缓存（内存）**：
   - 基于堆内/堆外内存
   - 使用 TinyLFU 或 LRU 淘汰策略
   - 每个 key/namespace 组合有独立的缓存条目数限制

2. **L2 缓存（扩展内存）**：
   - 可选的第二级缓存
   - 支持更多状态条目的缓存
   - 支持托管内存模式

3. **自适应 bypass 机制**：
   - 根据缓存命中率动态决定是否启用缓存
   - 使用滑动窗口统计命中率
   - 低命中率时自动切换到 bypass 模式

4. **脏数据写回**：
   - 支持 write-through（同步写回）或 write-behind（异步写回）

---

### 2.2 flink-statebackend-cached-plus - 增强版缓存实现

这是 `flink-statebackend-cached` 的一个**分支/增强版本**，具有相似的架构但可能有不同的优化策略或 API 设计。

- 目录结构与 `flink-statebackend-cached` 类似
- 类名带有 `cacheplus` 包路径（如 `CachingPlusStateBackend`）
- 提供额外的缓存优化特性

---

### 2.3 flink-statebackend-cachekit - 缓存框架抽象层

这是一个**可扩展的缓存框架基础实现**，设计为生产级缓存框架的起点。

#### 主要组件

| 文件 | 功能描述 |
|------|----------|
| `CacheKitStateBackend.java` | 最小化可扩展的状态后端包装器 |
| `CacheKitKeyedStateBackend.java` | 带缓存支持的有键状态后端 |
| `CacheKitStateBackendFactory.java` | 工厂类 |

#### 缓存策略（cachekit）

| 文件 | 功能描述 |
|------|----------|
| `CachePolicy.java` | 缓存策略接口 |
| `CachePolicyType.java` | 缓存策略类型枚举 |
| `LruCachePolicy.java` | LRU 缓存实现 |
| `CaffeineCachePolicy.java` | 基于 Caffeine 的缓存实现 |
| `PresenceCacheImplementation.java` | 存在性缓存实现 |

#### 状态包装（cachekit）

| 文件 | 功能描述 |
|------|----------|
| `CachedInternalValueState.java` | 带缓存的 ValueState |
| `CachedInternalMapState.java` | 带缓存的 MapState |
| `CachedInternalState.java` | 通用缓存状态接口 |

---

### 2.4 flink-statebackend-rocksdb - RocksDB 状态后端

这是原生 Flink 的 RocksDB 状态后端实现，提供基于磁盘的状态存储。

#### 核心组件

| 类别 | 文件 | 功能 |
|------|------|------|
| **后端** | `RocksDBStateBackend.java` | RocksDB 状态后端主类（已废弃，推荐 `EmbeddedRocksDBStateBackend`） |
| | `EmbeddedRocksDBStateBackend.java` | 嵌入式 RocksDB 状态后端 |
| **有键状态** | `RocksDBKeyedStateBackend.java` | 管理有键状态的 RocksDB 后端 |
| | `RocksDBKeyedStateBackendBuilder.java` | 构建器模式创建 RocksDB 后端 |
| **状态类型** | `RocksDBValueState.java` | ValueState 的 RocksDB 实现 |
| | `RocksDBListState.java` | ListState 的 RocksDB 实现 |
| | `RocksDBMapState.java` | MapState 的 RocksDB 实现 |
| | `RocksDBAggregatingState.java` | AggregatingState 的 RocksDB 实现 |
| | `RocksDBReducingState.java` | ReducingState 的 RocksDB 实现 |
| **快照策略** | `RocksIncrementalSnapshotStrategy.java` | 增量检查点策略 |
| | `RocksNativeFullSnapshotStrategy.java` | 全量快照策略 |
| | `RocksDBSnapshotStrategyBase.java` | 快照策略基类 |
| **恢复** | `RocksDBRestoreOperation.java` | 状态恢复操作 |
| | `RocksDBIncrementalRestoreOperation.java` | 增量恢复操作 |
| | `RocksDBFullRestoreOperation.java` | 全量恢复操作 |
| **配置** | `RocksDBOptions.java` | RocksDB 配置选项 |
| | `RocksDBMemoryConfiguration.java` | 内存配置 |
| | `PredefinedOptions.java` | 预定义配置选项 |
| **工具** | `RocksDBWriteBatchWrapper.java` | 批量写入包装器 |
| | `RocksIteratorWrapper.java` | 迭代器包装器 |
| | `RocksDBOperationUtils.java` | 操作工具类 |
| **TTL** | `RocksDbTtlCompactFiltersManager.java` | TTL 压缩过滤器管理 |

#### RocksDB 核心特性

1. **增量检查点（Incremental Checkpointing）**：
   - 只上传与上次检查点不同的 SST 文件
   - 大幅减少检查点数据量

2. **内存管理**：
   - 支持托管内存模式
   - 可配置 write buffer、index、filter 内存比例

3. **本地 RocksDB 实例**：
   - 每个任务管理器有独立的 RocksDB 实例
   - 状态存储在 TaskManager 本地磁盘

---

### 2.5 flink-statebackend-changelog - Changelog 状态后端

实现**状态变更日志（Changelog）**功能，将状态变更记录到持久化日志中。

#### 核心组件

| 文件 | 功能描述 |
|------|----------|
| `ChangelogStateBackend.java` | Changelog 状态后端主类 |
| `AbstractChangelogStateBackend.java` | 抽象基类 |
| `ChangelogKeyedStateBackend.java` | 带 Changelog 支持的有键状态后端 |
| `ChangelogStateFactory.java` | 状态工厂 |

#### 状态类型包装

| 文件 | 功能描述 |
|------|----------|
| `ChangelogValueState.java` | 带 Changelog 的 ValueState |
| `ChangelogListState.java` | 带 Changelog 的 ListState |
| `ChangelogMapState.java` | 带 Changelog 的 MapState |
| `ChangelogAggregatingState.java` | 带 Changelog 的 AggregatingState |
| `ChangelogReducingState.java` | 带 Changelog 的 ReducingState |

#### 日志与恢复

| 文件 | 功能描述 |
|------|----------|
| `KvStateChangeLogger.java` | 状态变更日志记录接口 |
| `KvStateChangeLoggerImpl.java` | 实现类 |
| `AbstractStateChangeLogger.java` | 抽象基类 |
| `ChangelogBackendRestoreOperation.java` | Changelog 恢复操作 |
| `ChangelogApplierFactoryImpl.java` | 变更应用工厂 |

#### 核心特性

1. **工作原理**：
   - 状态变更同时写入底层后端和 Changelog
   - 周期性将 Changelog 具体化（materialization）到远程存储
   - 故障恢复时从 Changelog 重放状态变更

2. **优势**：
   - 减少 Checkpoint 时的 I/O
   - 提供更细粒度的恢复点
   - 支持更长的 Checkpoint 间隔

---

### 2.6 flink-statebackend-heap-spillable - 堆内存可溢出状态后端

实现**堆内存可溢出**机制，当堆内存不足时自动将状态溢出到磁盘。

#### 核心组件

| 文件 | 功能描述 |
|------|----------|
| `SkipListValueSerializer.java` | SkipList 值序列化器 |
| `SkipListKeySerializer.java` | SkipList 键序列化器 |
| `CopyOnWriteSkipListStateMap.java` | 写时复制 SkipList 状态映射 |
| `CopyOnWriteSkipListStateMapSnapshot.java` | 快照实现 |

#### 空间管理

| 文件 | 功能描述 |
|------|----------|
| `Allocator.java` | 内存分配器 |
| `Chunk.java` | 内存块 |
| `SpaceUtils.java` | 空间工具类 |
| `Constants.java` | 常量定义 |
| `LevelIndexHeader.java` | 层级索引头 |
| `OnHeapLevelIndexHeader.java` | 堆上层级索引头 |

---

### 2.7 flink-statebackend-common - 公共工具模块

提供各状态后端共享的工具类和指标。

| 文件 | 功能描述 |
|------|----------|
| `ChangelogMaterializationMetricGroup.java` | Changelog 具体化指标组 |
| `PeriodicMaterializationManager.java` | 周期性具体化管理器 |

---

## 3. 缓存架构详解

### 3.1 CachingStateBackend 架构

```
┌─────────────────────────────────────────────────────────┐
│                   CachingStateBackend                    │
│  (包装器：L1/L2 缓存层)                                   │
│  - delegateBackend: 底层后端 (如 RocksDB)               │
│  - L1 缓存：堆内/堆外内存 (LRU/TinyLFU)                 │
│  - L2 缓存：扩展内存 (可选)                              │
└───────────────────────┬─────────────────────────────────┘
                        │
                        ▼
┌─────────────────────────────────────────────────────────┐
│              CachingKeyedStateBackend<K>                 │
│  - delegateKeyedStateBackend: RocksDB 后端             │
│  - registeredStates: 已注册的状态集合                    │
│  - 缓存策略配置                                          │
└───────────────────────┬─────────────────────────────────┘
                        │
        ┌───────────────┼───────────────┐
        ▼               ▼               ▼
┌──────────────┐ ┌──────────────┐ ┌──────────────┐
│CachingInternal│ │CachingInternal│ │CachingInternal│
│ValueState    │ │MapState       │ │ListState     │
│              │ │              │ │              │
│ L1/L2 Cache │ │ L1/L2 Cache │ │ L1/L2 Cache │
│ (Value)      │ │ (Map Entry)  │ │ (List)      │
└──────────────┘ └──────────────┘ └──────────────┘
        │               │               │
        └───────────────┼───────────────┘
                        ▼
        ┌──────────────────────────────────┐
        │      RocksDB (底层存储)           │
        │  - 序列化键值对                   │
        │  - 磁盘持久化                     │
        │  - Checkpoint/恢复               │
        └──────────────────────────────────┘
```

### 3.2 W-TinyLFU 缓存算法

项目实现了 **W-TinyLFU (Window Tiny Least Frequently Used)** 缓存淘汰算法：

```
┌─────────────────────────────────────────┐
│           W-TinyLFU 缓存结构             │
├─────────────────────────────────────────┤
│  ┌─────────────┐  ┌─────────────────┐  │
│  │   Window    │  │     Main        │  │
│  │   Cache    │  │     Cache       │  │
│  │  (1% 大小)  │  │   (99% 大小)   │  │
│  │    LRU     │  │  ┌───────────┐ │  │
│  │             │  │  │ Probation │ │  │
│  │             │  │  │   (待淘汰) │ │  │
│  │             │  │  ├───────────┤ │  │
│  │             │  │  │ Protected  │ │  │
│  │             │  │  │  (保护区)  │ │  │
│  └─────────────┘  │  └───────────┘ │  │
│                  └─────────────────┘  │
├─────────────────────────────────────────┤
│     CountMinSketch (频率统计)            │
│     - 记录每个 key 的访问频率            │
│     - 用于淘汰决策                       │
└─────────────────────────────────────────┘
```

---

## 4. 使用方式与配置

### 4.1 配置示例

```java
// 使用 CachingStateBackend 包装 RocksDB
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// 创建 RocksDB 后端作为底层
EmbeddedRocksDBStateBackend rocksDBBackend = new EmbeddedRocksDBStateBackend();

// 创建带缓存的包装器
CachingStateBackend cachingBackend = new CachingStateBackend(
    rocksDBBackend,
    10000,      // L1 缓存大小
    50000,      // L2 缓存大小
    1000,       // 最大活跃命名空间数
    256,        // 最大缓存内存 (MB)
    CachingStateBackendFactory.CachePolicyType.TINY_LFU,  // 缓存策略
    // ... 更多配置
);

env.setStateBackend(cachingBackend);
```

### 4.2 关键配置参数

| 参数 | 说明 |
|------|------|
| `L1_CACHE_SIZE` | L1 缓存条目数 |
| `L2_CACHE_SIZE` | L2 缓存条目数 |
| `MAX_ACTIVE_NAMESPACES` | 最大活跃命名空间数 |
| `MAX_CACHE_MEMORY_MB` | 最大缓存内存 (MB) |
| `CACHE_POLICY` | 缓存策略 (TINY_LFU, LRU, NO_OP) |
| `BYPASS_ENABLED` | 是否启用自适应 bypass |
| `MAP_KEY_PRESENCE_CACHE_ENABLED` | Map 键存在性缓存 |

---

## 5. 模块依赖关系

```
flink-statebackend-cached
    ├── flink-statebackend-rocksdb (通过 delegateBackend)
    ├── flink-core (基础类型和接口)
    └── flink-runtime (状态后端接口)

flink-statebackend-cachekit
    ├── flink-statebackend-rocksdb
    └── flink-core

flink-statebackend-changelog
    ├── flink-statebackend-rocksdb
    ├── flink-statebackend-common
    └── flink-runtime
```

---

## 6. 总结

这是一个**专注于状态访问性能优化的 Flink 扩展项目**，其核心创新在于：

1. **多级缓存架构**：L1/L2 缓存层大幅减少 RocksDB I/O
2. **W-TinyLFU 算法**：智能淘汰策略，兼顾热点数据和频率
3. **自适应 bypass**：根据命中率动态调整缓存策略
4. **模块化设计**：cachekit 提供通用框架，便于扩展
5. **完整生态**：涵盖 RocksDB 优化、Changelog、Heap Spillable 等多种后端

这个项目特别适合**状态密集型流处理应用**，如：
- 窗口聚合
- 复杂事件处理 (CEP)
- 状态ful 实时计算
- 大状态 join 场景
