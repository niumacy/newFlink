---
title: "Caching State Backends - Project Architecture"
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

# Caching State Backends - Project Architecture

This document describes the architecture of the **Caching State Backends** project, which extends Apache Flink's state management with multi-level caching mechanisms to improve state access performance.

## 1. Project Overview

This is an extension project based on **Apache Flink 1.16-SNAPSHOT** that enhances the native Flink state backends with advanced caching capabilities. The core module is located in the `flink-state-backends` directory.

```
flink_statebackend_cached/
├── flink-state-backends/              # Core state backend modules
│   ├── flink-statebackend-cached/     # ★ Core: L1/L2 Caching State Backend
│   ├── flink-statebackend-cached-plus/# ★ Core: Enhanced Caching Implementation
│   ├── flink-statebackend-cachekit/   # ★ Core: Cache Framework Abstraction
│   ├── flink-statebackend-rocksdb/    # RocksDB State Backend
│   ├── flink-statebackend-changelog/  # Changelog State Backend
│   ├── flink-statebackend-heap-spillable/ # Heap Spillable State Backend
│   └── flink-statebackend-common/    # Common Utilities
├── flink-runtime/                     # Flink Runtime Core
├── flink-core/                        # Flink Core API
└── docs/                              # Documentation
```

---

## 2. Core Modules

### 2.1 flink-statebackend-cached - L1/L2 Caching State Backend (Core Innovation Module)

This is the core innovation module that implements a **two-level caching architecture** to accelerate RocksDB state access.

#### Main Components

| File | Description |
|------|-------------|
| `CachingStateBackend.java` | Wraps other state backends (e.g., RocksDB) with L1/L2 caching layer |
| `CachingKeyedStateBackend.java` | Keyed state backend with caching, wrapping underlying RocksDB |
| `CachingStateBackendFactory.java` | Factory class for creating and configuring caching backend |
| `CachingInternalValueState.java` | Cached ValueState implementation |
| `CachingInternalMapState.java` | Cached MapState implementation |
| `CachingInternalListState.java` | Cached ListState implementation |
| `CachingInternalAggregatingState.java` | Cached AggregatingState implementation |

#### Cache Policy Implementations

| File | Description |
|------|-------------|
| `TinyLFUMap.java` | **W-TinyLFU** cache eviction algorithm combining small window cache + large main cache |
| `LRUMap.java` | LRU (Least Recently Used) cache eviction strategy |
| `NoOpCachePolicy.java` | No-op cache strategy (disable caching) |
| `CachePolicy.java` | Cache policy interface definition |

#### Cache Optimization Components

| File | Description |
|------|-------------|
| `PrimitivePresenceCache.java` | Primitive type presence cache (optimize key existence checks) |
| `OffHeapKVStore.java` | Off-heap memory key-value store |
| `ManagedPagePool.java` | Off-heap memory page pool management |
| `CacheEntry.java` | Cache entry encapsulation (with value and metadata) |

#### Core Features

1. **L1 Cache (Memory)**:
   - Based on on-heap/off-heap memory
   - Uses TinyLFU or LRU eviction policy
   - Independent cache entry limit per key/namespace combination

2. **L2 Cache (Extended Memory)**:
   - Optional second-level cache
   - Supports more state entries
   - Supports managed memory mode

3. **Adaptive Bypass Mechanism**:
   - Dynamically decides whether to enable caching based on cache hit rate
   - Uses sliding window to track hit rate
   - Automatically switches to bypass mode when hit rate is low

4. **Dirty Data Write-back**:
   - Supports write-through (synchronous) or write-behind (asynchronous)

---

### 2.2 flink-statebackend-cached-plus - Enhanced Caching Implementation

This is a **branch/enhanced version** of `flink-statebackend-cached` with similar architecture but potentially different optimization strategies or API design.

- Directory structure similar to `flink-statebackend-cached`
- Class names use `cacheplus` package path (e.g., `CachingPlusStateBackend`)
- Provides additional caching optimization features

---

### 2.3 flink-statebackend-cachekit - Cache Framework Abstraction Layer

This is a **minimal, extensible cache framework** used as the starting point for production caching implementations.

#### Main Components

| File | Description |
|------|-------------|
| `CacheKitStateBackend.java` | Minimal extensible state backend wrapper |
| `CacheKitKeyedStateBackend.java` | Keyed state backend with cache support |
| `CacheKitStateBackendFactory.java` | Factory class |

#### Cache Policies (cachekit)

| File | Description |
|------|-------------|
| `CachePolicy.java` | Cache policy interface |
| `CachePolicyType.java` | Cache policy type enumeration |
| `LruCachePolicy.java` | LRU cache implementation |
| `CaffeineCachePolicy.java` | Caffeine-based cache implementation |
| `PresenceCacheImplementation.java` | Presence cache implementation |

#### State Wrappers (cachekit)

| File | Description |
|------|-------------|
| `CachedInternalValueState.java` | Cached ValueState |
| `CachedInternalMapState.java` | Cached MapState |
| `CachedInternalState.java` | General cached state interface |

---

### 2.4 flink-statebackend-rocksdb - RocksDB State Backend

This is the native Flink RocksDB state backend implementation, providing disk-based state storage.

#### Core Components

| Category | File | Function |
|----------|------|----------|
| **Backend** | `RocksDBStateBackend.java` | Main RocksDB state backend class (deprecated, use `EmbeddedRocksDBStateBackend`) |
| | `EmbeddedRocksDBStateBackend.java` | Embedded RocksDB state backend |
| **Keyed State** | `RocksDBKeyedStateBackend.java` | RocksDB backend for keyed state |
| | `RocksDBKeyedStateBackendBuilder.java` | Builder for creating RocksDB backend |
| **State Types** | `RocksDBValueState.java` | ValueState implementation for RocksDB |
| | `RocksDBListState.java` | ListState implementation for RocksDB |
| | `RocksDBMapState.java` | MapState implementation for RocksDB |
| | `RocksDBAggregatingState.java` | AggregatingState implementation for RocksDB |
| | `RocksDBReducingState.java` | ReducingState implementation for RocksDB |
| **Snapshot Strategies** | `RocksIncrementalSnapshotStrategy.java` | Incremental checkpoint strategy |
| | `RocksNativeFullSnapshotStrategy.java` | Full snapshot strategy |
| | `RocksDBSnapshotStrategyBase.java` | Base class for snapshot strategies |
| **Restore** | `RocksDBRestoreOperation.java` | State restore operation |
| | `RocksDBIncrementalRestoreOperation.java` | Incremental restore operation |
| | `RocksDBFullRestoreOperation.java` | Full restore operation |
| **Configuration** | `RocksDBOptions.java` | RocksDB configuration options |
| | `RocksDBMemoryConfiguration.java` | Memory configuration |
| | `PredefinedOptions.java` | Predefined configuration options |
| **Utilities** | `RocksDBWriteBatchWrapper.java` | Batch write wrapper |
| | `RocksIteratorWrapper.java` | Iterator wrapper |
| | `RocksDBOperationUtils.java` | Operation utilities |
| **TTL** | `RocksDbTtlCompactFiltersManager.java` | TTL compact filter management |

#### RocksDB Core Features

1. **Incremental Checkpointing**:
   - Only uploads SST files that differ from the previous checkpoint
   - Significantly reduces checkpoint data volume

2. **Memory Management**:
   - Supports managed memory mode
   - Configurable write buffer, index, filter memory ratios

3. **Local RocksDB Instances**:
   - Each task manager has its own RocksDB instance
   - State stored on TaskManager local disk

---

### 2.5 flink-statebackend-changelog - Changelog State Backend

Implements **State Changelog** functionality by recording state changes to a persistent log.

#### Core Components

| File | Description |
|------|-------------|
| `ChangelogStateBackend.java` | Main Changelog state backend class |
| `AbstractChangelogStateBackend.java` | Abstract base class |
| `ChangelogKeyedStateBackend.java` | Keyed state backend with Changelog support |
| `ChangelogStateFactory.java` | State factory |

#### State Type Wrappers

| File | Description |
|------|-------------|
| `ChangelogValueState.java` | ValueState with Changelog |
| `ChangelogListState.java` | ListState with Changelog |
| `ChangelogMapState.java` | MapState with Changelog |
| `ChangelogAggregatingState.java` | AggregatingState with Changelog |
| `ChangelogReducingState.java` | ReducingState with Changelog |

#### Logging and Recovery

| File | Description |
|------|-------------|
| `KvStateChangeLogger.java` | State change log recording interface |
| `KvStateChangeLoggerImpl.java` | Implementation |
| `AbstractStateChangeLogger.java` | Abstract base class |
| `ChangelogBackendRestoreOperation.java` | Changelog restore operation |
| `ChangelogApplierFactoryImpl.java` | Change applier factory |

#### Core Features

1. **Working Principle**:
   - State changes are written to both the underlying backend and Changelog
   - Periodically materializes Changelog to remote storage
   - Replays state changes from Changelog during failure recovery

2. **Advantages**:
   - Reduces I/O during checkpointing
   - Provides finer-grained recovery points
   - Supports longer checkpoint intervals

---

### 2.6 flink-statebackend-heap-spillable - Heap Spillable State Backend

Implements **heap memory spillable** mechanism that automatically spills state to disk when heap memory is insufficient.

#### Core Components

| File | Description |
|------|-------------|
| `SkipListValueSerializer.java` | SkipList value serializer |
| `SkipListKeySerializer.java` | SkipList key serializer |
| `CopyOnWriteSkipListStateMap.java` | Copy-on-write SkipList state map |
| `CopyOnWriteSkipListStateMapSnapshot.java` | Snapshot implementation |

#### Space Management

| File | Description |
|------|-------------|
| `Allocator.java` | Memory allocator |
| `Chunk.java` | Memory chunk |
| `SpaceUtils.java` | Space utilities |
| `Constants.java` | Constants |
| `LevelIndexHeader.java` | Level index header |
| `OnHeapLevelIndexHeader.java` | On-heap level index header |

---

### 2.7 flink-statebackend-common - Common Utilities Module

Provides shared utility classes and metrics for various state backends.

| File | Description |
|------|-------------|
| `ChangelogMaterializationMetricGroup.java` | Changelog materialization metrics group |
| `PeriodicMaterializationManager.java` | Periodic materialization manager |

---

## 3. Caching Architecture Details

### 3.1 CachingStateBackend Architecture

```
┌─────────────────────────────────────────────────────────┐
│                   CachingStateBackend                    │
│  (Wrapper: L1/L2 Cache Layer)                          │
│  - delegateBackend: Underlying backend (e.g., RocksDB) │
│  - L1 Cache: On/off-heap (LRU/TinyLFU)                │
│  - L2 Cache: Extended memory (optional)               │
└───────────────────────┬─────────────────────────────────┘
                        │
                        ▼
┌─────────────────────────────────────────────────────────┐
│              CachingKeyedStateBackend<K>               │
│  - delegateKeyedStateBackend: RocksDB backend         │
│  - registeredStates: Registered state collection      │
│  - Cache policy configuration                         │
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
        │      RocksDB (Underlying Storage) │
        │  - Serialized key-value pairs    │
        │  - Disk persistence              │
        │  - Checkpoint/Recovery           │
        └──────────────────────────────────┘
```

### 3.2 W-TinyLFU Cache Algorithm

The project implements **W-TinyLFU (Window Tiny Least Frequently Used)** cache eviction algorithm:

```
┌─────────────────────────────────────────┐
│           W-TinyLFU Cache Structure    │
├─────────────────────────────────────────┤
│  ┌─────────────┐  ┌─────────────────┐  │
│  │   Window    │  │     Main         │  │
│  │   Cache    │  │     Cache        │  │
│  │  (1% size) │  │   (99% size)     │  │
│  │    LRU     │  │  ┌───────────┐ │  │
│  │             │  │  │ Probation │ │  │
│  │             │  │  │ (evict)   │ │  │
│  │             │  │  ├───────────┤ │  │
│  │             │  │  │ Protected  │ │  │
│  │             │  │  │            │ │  │
│  └─────────────┘  │  └───────────┘ │  │
│                  └─────────────────┘  │
├─────────────────────────────────────────┤
│     CountMinSketch (Frequency Stats)   │
│     - Records access frequency         │
│     - Used for eviction decisions      │
└─────────────────────────────────────────┘
```

---

## 4. Usage and Configuration

### 4.1 Configuration Example

```java
// Use CachingStateBackend to wrap RocksDB
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// Create RocksDB backend as underlying storage
EmbeddedRocksDBStateBackend rocksDBBackend = new EmbeddedRocksDBStateBackend();

// Create caching wrapper
CachingStateBackend cachingBackend = new CachingStateBackend(
    rocksDBBackend,
    10000,      // L1 cache size
    50000,      // L2 cache size
    1000,       // Max active namespaces
    256,        // Max cache memory (MB)
    CachingStateBackendFactory.CachePolicyType.TINY_LFU,  // Cache policy
    // ... more configuration
);

env.setStateBackend(cachingBackend);
```

### 4.2 Key Configuration Parameters

| Parameter | Description |
|-----------|-------------|
| `L1_CACHE_SIZE` | L1 cache entry count |
| `L2_CACHE_SIZE` | L2 cache entry count |
| `MAX_ACTIVE_NAMESPACES` | Maximum active namespace count |
| `MAX_CACHE_MEMORY_MB` | Maximum cache memory (MB) |
| `CACHE_POLICY` | Cache policy (TINY_LFU, LRU, NO_OP) |
| `BYPASS_ENABLED` | Enable adaptive bypass |
| `MAP_KEY_PRESENCE_CACHE_ENABLED` | Map key presence cache |

---

## 5. Module Dependencies

```
flink-statebackend-cached
    ├── flink-statebackend-rocksdb (via delegateBackend)
    ├── flink-core (base types and interfaces)
    └── flink-runtime (state backend interfaces)

flink-statebackend-cachekit
    ├── flink-statebackend-rocksdb
    └── flink-core

flink-statebackend-changelog
    ├── flink-statebackend-rocksdb
    ├── flink-statebackend-common
    └── flink-runtime
```

---

## 6. Summary

This is an **Apache Flink extension focused on state access performance optimization**, with core innovations including:

1. **Multi-level Caching Architecture**: L1/L2 cache layers significantly reduce RocksDB I/O
2. **W-TinyLFU Algorithm**: Intelligent eviction strategy balancing hot data and frequency
3. **Adaptive Bypass**: Dynamically adjusts caching strategy based on hit rate
4. **Modular Design**: cachekit provides a common framework for easy extension
5. **Complete Ecosystem**: Covers RocksDB optimization, Changelog, Heap Spillable, and more

This project is especially suitable for **state-intensive stream processing applications**, such as:
- Window aggregation
- Complex Event Processing (CEP)
- Stateful real-time computation
- Large state join scenarios
