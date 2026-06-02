# 🗄️ Mini Redis — 轻量级KV存储服务器

> **作者：寿壮 | C++17 | Linux epoll | 2026年5月**

一个类 Redis 协议的轻量级 KV 存储服务器，支持 SET/GET/DEL/EXPIRE/TTL、List 类型、LRU 淘汰、AOF 持久化。基于 epoll 网络框架，约 750 行单文件实现。

---

## 📸 运行截图

<!-- TODO：替换为实际截图 -->

```bash
$ ./mini_redis
[Mini Redis v1.0.0] Listening on port 6379

# 另开终端测试
$ nc localhost 6379
PING
+PONG
SET name zhangsan
+OK
GET name
$8
zhangsan
EXPIRE name 10
:1
TTL name
:7
LPUSH fruits apple banana cherry
:3
LRANGE fruits 0 -1
*3
$6
cherry
$6
banana
$5
apple
INFO
+Mini Redis v1.0.0 | Keys: 3 | Lists: 1 | LRU nodes: 4 | AOF enabled
```

---

## 🏗️ 架构设计

```
                   ┌──────────────┐
                   │  redis-cli /  │
                   │  nc / Client  │
                   └──────┬───────┘
                          │ TCP (RESP 协议)
                          ▼
    ┌──────────────────────────────────────────────┐
    │           Mini Redis Server                   │
    │                                               │
    │  ┌─────────────────────────────────────────┐  │
    │  │  Network Layer (epoll ET)                │  │
    │  │  - accept 循环到 EAGAIN                  │  │
    │  │  - read 循环到 EAGAIN (非阻塞)           │  │
    │  └────────────────┬────────────────────────┘  │
    │                   │                            │
    │  ┌────────────────▼────────────────────────┐  │
    │  │  Command Parser                          │  │
    │  │  split_cmd() → 命令分发 → handler       │  │
    │  └────────────────┬────────────────────────┘  │
    │                   │                            │
    │     ┌─────────────┼─────────────┐              │
    │     ▼             ▼             ▼              │
    │  ┌──────┐  ┌──────────┐  ┌──────────┐        │
    │  │KV Store│  │List Store│  │ Expire   │        │
    │  │SET/GET │  │LPUSH/RPOP│  │EXPIRE/TTL│        │
    │  │DEL     │  │LLEN/LRANGE│ │定期删除   │        │
    │  └───┬──┘  └─────┬────┘  └─────┬────┘        │
    │      │           │             │              │
    │  ┌───▼───────────▼─────────────▼──────┐       │
    │  │  LRU 淘汰 (Hash + 双向链表)         │       │
    │  │  容量: 1000 keys                    │       │
    │  │  淘汰策略: O(1) evict tail          │       │
    │  └────────────────┬───────────────────┘       │
    │                   │                            │
    │  ┌────────────────▼──────────────────────┐    │
    │  │  AOF 持久化                            │    │
    │  │  - 每次写操作 append 到 redis.aof      │    │
    │  │  - 每秒 fsync 刷盘                     │    │
    │  │  - 启动时 load AOF 恢复数据            │    │
    │  └───────────────────────────────────────┘    │
    └──────────────────────────────────────────────┘
```

---

## ✨ 核心特性

| 特性 | 实现 | 说明 |
|------|------|------|
| **网络层** | epoll ET + 非阻塞IO | 循环 accept/read 到 EAGAIN |
| **KV 存储** | `unordered_map<string, string>` | SET / GET / DEL / EXISTS |
| **List 类型** | `deque<string>` | LPUSH / RPUSH / LPOP / RPOP / LLEN / LRANGE |
| **过期机制** | TTL 时间戳 + 惰性删除 + 定期删除 | EXPIRE / TTL / PERSIST |
| **LRU 淘汰** | 哈希表 + 双向链表 | O(1) 访问/插入/删除，最大 1000 keys |
| **AOF 持久化** | 追加写日志 + 每秒 fsync | 启动时自动加载恢复数据 |
| **管理命令** | PING / INFO / DBSIZE / FLUSHALL | 运维调试 |
| **信号处理** | SIGINT/SIGTERM | 收到 Ctrl+C 后 flush AOF 再退出 |

---

## 📁 项目结构

```
MiniRedis/
├── mini_redis.cpp           # 单文件完整版 (752行) — 推荐面试展示
├── split/                   # 模块拆分版 (1922行) — 展示工程化能力
│   ├── main.cpp             # 入口
│   ├── redis_server.h/cpp   # 网络层 (epoll 事件循环)
│   ├── redis_common.h/cpp   # 公共工具 (split_cmd, set_nonblocking)
│   ├── kv_store.h/cpp       # KV 存储模块
│   ├── list_store.h/cpp     # List 类型存储
│   ├── expire_manager.h/cpp # 过期管理 (惰性删除 + 定期删除)
│   ├── command_dispatcher.h/cpp # 命令分发
│   └── aof_manager.h/cpp    # AOF 持久化
├── Makefile                 # 编译 + 测试 + 压测
└── README.md                # 本文件
```

> **单文件版：752 行 | 拆分版：1922 行（8 模块）| 无外部依赖**

---

## 🔧 快速开始

### 环境要求

- **OS**: Linux (Ubuntu 20.04+ / CentOS 7+)
- **编译器**: g++ 9.0+ (需要 C++17)
- **无外部库依赖**

### 编译运行

```bash
# 编译
make

# 运行（默认端口 6379）
./mini_redis

# 指定端口
./mini_redis 6380

# 运行全部测试
make test
```

### 手动编译

```bash
# 单文件版
g++ -std=c++17 -O2 -Wall -Wextra -o mini_redis mini_redis.cpp

# 拆分版
cd split && make
```

### 测试命令

```bash
# 使用 nc (netcat) 连接
nc localhost 6379

# 基础 KV 操作
SET key1 value1
GET key1
DEL key1

# 过期操作
SET tmp hello
EXPIRE tmp 10
TTL tmp

# List 操作
LPUSH mylist a b c
LRANGE mylist 0 -1
RPOP mylist

# 管理命令
PING
INFO
DBSIZE
FLUSHALL
```

---

## 🧠 技术要点

### 1. LRU 淘汰算法

```cpp
// 数据结构：哈希表 + 双向链表
unordered_map<string, LRUNode*> lru_index;  // O(1) 查找
LRUNode *lru_head;  // 最近访问
LRUNode *lru_tail;  // 最久未访问

// 访问：移到头部 (O(1))
lru_move_to_head(node);

// 淘汰：删除尾部 (O(1))
lru_evict_tail();

// 容量满时自动淘汰
if (lru_index.size() >= MAX_CAPACITY) {
    lru_evict_tail();
}
```

> 💡 这是面试高频手撕题！核心操作都是 O(1)，LeetCode 146 同款

### 2. 过期删除策略

| 策略 | 实现 | 触发时机 |
|------|------|---------|
| **惰性删除** | 访问 key 时检查 TTL | GET / EXISTS 等读操作 |
| **定期删除** | 每隔 100ms 随机抽检 20 个 key | epoll 事件循环中轮询 |

> 参考 Redis 实际策略：惰性 + 定期，平衡 CPU 和内存

### 3. AOF 持久化

```cpp
// 写操作追加到 AOF 文件
void aof_append(const string& cmd) {
    aof_stream << cmd << endl;
}

// 每秒 fsync 刷盘
if (now_ms() - last_sync > AOF_FSYNC_SEC * 1000) {
    aof_stream.flush();
    fsync(aof_fd);
}

// 启动时加载恢复
void aof_load() {
    // 逐行读取 redis.aof，重放所有写命令
}
```

### 4. epoll 网络框架

```cpp
// 与 Web 服务器项目共用同一套 epoll 框架
int epfd = epoll_create1(0);
epoll_ctl(epfd, EPOLL_CTL_ADD, listen_fd, &ev);

while (running) {
    int n = epoll_wait(epfd, events, MAX_EVENTS, PERIODIC_MS);
    for (int i = 0; i < n; i++) {
        if (events[i].data.fd == listen_fd) {
            // 新连接 → accept 循环
        } else {
            // 客户端数据 → read 循环 → 命令处理
        }
    }
    // 定期删除过期 key
    expire_periodic_check();
}
```

---

## 📊 支持的命令

| 命令 | 类型 | 说明 |
|------|------|------|
| `PING` | 管理 | 返回 +PONG |
| `SET key value` | KV | 设置键值 |
| `GET key` | KV | 获取值 |
| `DEL key` | KV | 删除键 |
| `EXISTS key` | KV | 判断键是否存在 |
| `EXPIRE key seconds` | 过期 | 设置过期时间 |
| `TTL key` | 过期 | 查看剩余秒数 |
| `PERSIST key` | 过期 | 移除过期时间 |
| `LPUSH key v1 v2...` | List | 左侧推入 |
| `RPUSH key v1 v2...` | List | 右侧推入 |
| `LPOP key` | List | 左侧弹出 |
| `RPOP key` | List | 右侧弹出 |
| `LLEN key` | List | 列表长度 |
| `LRANGE key start stop` | List | 范围查询 |
| `INFO` | 管理 | 服务器信息 |
| `DBSIZE` | 管理 | 键数量 |
| `FLUSHALL` | 管理 | 清空所有数据 |

---

## 🔍 面试常问

| 问题 | 回答要点 |
|------|---------|
| **LRU 怎么实现 O(1)？** | 哈希表定位 + 双向链表维护访问顺序 |
| **过期删除怎么做的？** | 惰性删除（访问时检查）+ 定期删除（定时随机抽检） |
| **AOF 持久化原理？** | 每次写操作追加日志，每秒 fsync 刷盘，启动时重放 |
| **为什么用 epoll？** | select/poll 是 O(n) 遍历，epoll 用红黑树+回调 O(1) |
| **和真正的 Redis 差在哪？** | 单线程、内存存储、无主从/集群、RESP 协议简化 |

---

## 🚧 后续优化方向

- [ ] 支持更多数据类型：Hash / Set / Sorted Set
- [ ] 多线程并发处理（当前单线程）
- [ ] 完整 RESP 协议兼容（当前简化版）
- [ ] RDB 快照持久化
- [ ] 主从复制

---

## 📝 License

MIT

---

> 💡 这个项目是我对存储系统的实践探索。从 Redis 的核心数据结构（SDS/链表/跳表）出发，亲手实现了 KV 存储 + List + 过期 + LRU + AOF 这些 Redis 经典功能。面试时能清楚地解释每个模块的设计思路和权衡。
