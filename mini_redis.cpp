/**
 * ============================================================
 *  Mini Redis Server — Day12 整合优化完整版
 *  整合模块：网络层(epoll) + KV存储 + List类型 + 过期/TTL
 *           + LRU淘汰 + AOF持久化 + 管理命令(PING/INFO/DBSIZE/FLUSHALL)
 * ============================================================
 *  编译(Linux): g++ -std=c++17 -O2 -o mini_redis mini_redis.cpp
 *  运行:       ./mini_redis [port]        默认端口 6379
 *  测试:       nc localhost 6379
 * ============================================================
 */

// 📋【辅助-可复制】头文件区域 —— 理解即可，每次写网络程序都要包含
#include <iostream>
#include <string>
#include <unordered_map>
#include <list>
#include <vector>
#include <deque>
#include <ctime>
#include <fstream>
#include <sstream>
#include <algorithm>
#include <csignal>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/epoll.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <errno.h>

using namespace std;

// ======================== 全局配置 ========================
// 📋【辅助-可复制】
const string   VERSION          = "1.0.0";
const int      MAX_EVENTS       = 1024;      // epoll 最大监听事件数
const int      BUFFER_SIZE      = 4096;      // 读缓冲区大小
const int      DEFAULT_PORT     = 6379;      // 默认监听端口
const int      MAX_CAPACITY     = 1000;      // LRU 最大容量
const string   AOF_FILE         = "redis.aof";
const int      AOF_FSYNC_SEC    = 1;         // AOF 每秒刷盘
const int      PERIODIC_MS      = 100;       // 定期删除检查间隔(ms)

// ======================== 时间工具 ========================
// 📋【辅助-可复制】
static long long now_ms() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}
static long long now_sec() { return (long long)time(nullptr); }

// ======================== 字符串工具 ========================
// 📋【辅助-可复制】按空格分割命令行
static vector<string> split_cmd(const string &s) {
    vector<string> res;
    istringstream iss(s);
    string tok;
    while (iss >> tok) res.push_back(tok);
    return res;
}
static string to_lower(const string &s) {
    string r = s;
    for (auto &c : r) c = tolower(c);
    return r;
}

// ======================== 非阻塞设置 ========================
// ✋【核心-手打】网络编程基本功，面试会问
static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

// ====================================================================
// ✋【核心-手打】LRU 双向链表实现 —— 面试高频手撕题！
// 哈希表 + 双向链表，O(1) 访问 / 插入 / 删除
// ====================================================================
struct LRUNode {
    string   key;
    string   value;
    LRUNode *prev = nullptr;
    LRUNode *next = nullptr;
    LRUNode(const string &k, const string &v) : key(k), value(v) {}
};

// ---------- LRU 全局状态 ----------
LRUNode *lru_head = nullptr;    // 头部 = 最近访问
LRUNode *lru_tail = nullptr;    // 尾部 = 最久未访问
unordered_map<string, LRUNode*> lru_index;  // key → 节点

// ✋【核心-手打】把已有节点移到链表头部（最近访问）
static void lru_move_to_head(LRUNode *node) {
    if (!node || node == lru_head) return;
    // 1) 从原位置摘下
    if (node->prev) node->prev->next = node->next;
    if (node->next) node->next->prev = node->prev;
    if (node == lru_tail) lru_tail = node->prev;
    // 2) 插入头部
    node->prev = nullptr;
    node->next = lru_head;
    if (lru_head) lru_head->prev = node;
    lru_head = node;
    if (!lru_tail) lru_tail = node;
}

// ✋【核心-手打】淘汰链表尾部节点（最久未访问）
static void lru_evict_tail() {
    if (!lru_tail) return;
    LRUNode *victim = lru_tail;
    string   key    = victim->key;
    // 从链表摘下
    if (victim->prev) victim->prev->next = nullptr;
    else              lru_head = nullptr;
    lru_tail = victim->prev;
    // 从哈希表删除
    lru_index.erase(key);
    delete victim;
}

// 从 LRU 中删除指定 key 的节点
static void lru_remove(const string &key) {
    auto it = lru_index.find(key);
    if (it == lru_index.end()) return;
    LRUNode *node = it->second;
    if (node->prev) node->prev->next = node->next;
    if (node->next) node->next->prev = node->prev;
    if (node == lru_head) lru_head = node->next;
    if (node == lru_tail) lru_tail = node->prev;
    lru_index.erase(it);
    delete node;
}

// 清空 LRU 链表
static void lru_clear() {
    LRUNode *cur = lru_head;
    while (cur) {
        LRUNode *nxt = cur->next;
        delete cur;
        cur = nxt;
    }
    lru_head = nullptr;
    lru_tail = nullptr;
    lru_index.clear();
}

// ====================================================================
// ✋【核心-手打】KV 存储层 —— string 类型 + list 类型
// ====================================================================

// ---------- String 类型 ----------
unordered_map<string, string> string_kv;        // key → value

// ---------- List 类型 ----------
unordered_map<string, list<string>> list_kv;    // key → 链表

// ====================================================================
// ✋【核心-手打】过期策略 —— 惰性删除 + 定期删除
// ====================================================================
unordered_map<string, long long> expire_map;    // key → 过期时间戳(秒)

// 检查 key 是否过期，过期则删除，返回 true 表示已过期
static bool check_and_remove_expired(const string &key) {
    auto it = expire_map.find(key);
    if (it == expire_map.end()) return false;       // 没设过期时间
    if (it->second <= now_sec()) {                  // 已过期
        // 从各存储中删除
        string_kv.erase(key);
        list_kv.erase(key);
        lru_remove(key);
        expire_map.erase(it);
        return true;
    }
    return false;
}

// 定期删除：随机扫描一批 key，删除过期的（不递归，防栈溢出）
static void periodic_expire_scan() {
    if (expire_map.empty()) return;
    int checked = 0, deleted = 0;
    for (auto it = expire_map.begin(); it != expire_map.end() && checked < 100; ) {
        if (it->second <= now_sec()) {
            string key = it->first;
            it = expire_map.erase(it);
            string_kv.erase(key);
            list_kv.erase(key);
            lru_remove(key);
            deleted++;
        } else {
            ++it;
        }
        checked++;
    }
    // 如果删除比例超过 25%，再扫一轮（最多扫 3 轮）
    int rounds = 0;
    while (deleted * 4 >= checked && checked > 0 && rounds < 3) {
        checked = 0; deleted = 0;
        for (auto it = expire_map.begin(); it != expire_map.end() && checked < 100; ) {
            if (it->second <= now_sec()) {
                string key = it->first;
                it = expire_map.erase(it);
                string_kv.erase(key);
                list_kv.erase(key);
                lru_remove(key);
                deleted++;
            } else {
                ++it;
            }
            checked++;
        }
        rounds++;
    }
}

// ====================================================================
// ✋【核心-手打】AOF 持久化 —— 追加 / 加载 / 重写
// ====================================================================
ofstream   aof_ofs;                              // AOF 输出文件流
bool       is_loading = false;                   // 加载标志位，防止递归追加
long long  last_fsync = 0;
time_t     server_start = time(nullptr);         // 服务器启动时间
long long  total_commands = 0;                   // 已处理命令总数

// AOF 追加一条写命令
static void aof_append(const string &cmd) {
    if (is_loading || !aof_ofs.is_open()) return;
    aof_ofs << cmd << "\n";
    long long t = now_sec();
    if (t - last_fsync >= AOF_FSYNC_SEC) {
        aof_ofs.flush();
        last_fsync = t;
    }
}

// ✋【核心-手打】AOF 加载：启动时回放日志恢复数据
// 前向声明，因为 dispatch_cmd 在后面定义
static string dispatch_cmd(const vector<string> &args);

static void aof_load() {
    ifstream ifs(AOF_FILE);
    if (!ifs.is_open()) {
        cout << "[AOF] No existing AOF file, starting fresh." << endl;
        return;
    }
    is_loading = true;
    string line;
    int cnt = 0;
    while (getline(ifs, line)) {
        if (line.empty()) continue;
        vector<string> args = split_cmd(line);
        if (!args.empty()) {
            dispatch_cmd(args);  // 回放命令（is_loading=true，不会再次追加）
            cnt++;
        }
    }
    is_loading = false;
    cout << "[AOF] Loaded " << cnt << " commands from AOF." << endl;
}

// AOF 重写：遍历内存，生成最小命令集合
static void aof_rewrite() {
    string tmp = AOF_FILE + ".tmp";
    ofstream ofs(tmp);
    if (!ofs.is_open()) {
        cerr << "[AOF] Failed to create temp file for rewrite." << endl;
        return;
    }
    int cnt = 0;
    // 遍历 LRU 缓存中的所有 key（权威数据源）
    for (auto &[k, node] : lru_index) {
        // 检查是否过期
        auto eit = expire_map.find(k);
        if (eit != expire_map.end() && eit->second <= now_sec()) continue;
        ofs << "SET " << k << " " << node->value << "\n";
        // 如果有过期时间，写入 EXPIRE
        if (eit != expire_map.end()) {
            long long remain = eit->second - now_sec();
            if (remain > 0) ofs << "EXPIRE " << k << " " << remain << "\n";
        }
        cnt++;
    }
    // 遍历 list 类型
    for (auto &[k, lst] : list_kv) {
        auto eit = expire_map.find(k);
        if (eit != expire_map.end() && eit->second <= now_sec()) continue;
        ofs << "LPUSH " << k;
        for (const auto &v : lst) ofs << " " << v;
        ofs << "\n";
        if (eit != expire_map.end()) {
            long long remain = eit->second - now_sec();
            if (remain > 0) ofs << "EXPIRE " << k << " " << remain << "\n";
        }
        cnt++;
    }
    ofs.close();
    // 原子替换
    remove(AOF_FILE.c_str());
    rename(tmp.c_str(), AOF_FILE.c_str());
    // 重新打开 AOF 文件（追加模式）
    aof_ofs.close();
    aof_ofs.open(AOF_FILE, ios::app | ios::out);
    cout << "[AOF] Rewrite done, " << cnt << " keys written." << endl;
}

// ====================================================================
// ✋【核心-手打】命令处理器 —— 所有业务逻辑的入口
// 面试时能口述每个命令的实现逻辑
// ====================================================================

// ---------- PING ----------
static string cmd_ping(const vector<string> &args) {
    if (args.size() == 1) return "+PONG\r\n";
    // PING [message]
    return "+" + args[1] + "\r\n";
}

// ---------- SET key value ----------
static string cmd_set(const vector<string> &args) {
    if (args.size() < 3) return "-ERR wrong number of arguments for 'set' command\r\n";
    const string &key   = args[1];
    const string &value = args[2];

    check_and_remove_expired(key);

    // key 已存在 → 更新值并移到 LRU 头部
    auto it = lru_index.find(key);
    if (it != lru_index.end()) {
        it->second->value = value;
        string_kv[key] = value;
        lru_move_to_head(it->second);
    } else {
        // 新 key → 检查 LRU 容量
        if ((int)lru_index.size() >= MAX_CAPACITY) {
            lru_evict_tail();
        }
        LRUNode *node = new LRUNode(key, value);
        lru_move_to_head(node);
        lru_index[key] = node;
        string_kv[key] = value;
    }

    // AOF 记录
    aof_append("SET " + key + " " + value);
    return "+OK\r\n";
}

// ---------- GET key ----------
static string cmd_get(const vector<string> &args) {
    if (args.size() != 2) return "-ERR wrong number of arguments for 'get' command\r\n";
    const string &key = args[1];

    if (check_and_remove_expired(key)) return "$-1\r\n";

    auto it = lru_index.find(key);
    if (it == lru_index.end()) return "$-1\r\n";

    lru_move_to_head(it->second);
    return "$" + to_string(it->second->value.size()) + "\r\n" + it->second->value + "\r\n";
}

// ---------- DEL key [key ...] ----------
static string cmd_del(const vector<string> &args) {
    if (args.size() < 2) return "-ERR wrong number of arguments for 'del' command\r\n";
    int cnt = 0;
    for (size_t i = 1; i < args.size(); i++) {
        const string &key = args[i];
        check_and_remove_expired(key);
        if (string_kv.erase(key))      cnt++;
        if (list_kv.erase(key))        cnt++;
        if (expire_map.erase(key))     {}  // 不计入删除数
        lru_remove(key);
    }
    if (cnt > 0) {
        // AOF 记录
        string cmd = "DEL";
        for (size_t i = 1; i < args.size(); i++) cmd += " " + args[i];
        aof_append(cmd);
    }
    return ":" + to_string(cnt) + "\r\n";
}

// ---------- EXPIRE key seconds ----------
static string cmd_expire(const vector<string> &args) {
    if (args.size() != 3) return "-ERR wrong number of arguments for 'expire' command\r\n";
    const string &key = args[1];
    int seconds;
    try { seconds = stoi(args[2]); } catch (...) {
        return "-ERR value is not an integer or out of range\r\n";
    }
    if (seconds <= 0) {
        // seconds <= 0 等同于立即删除
        check_and_remove_expired(key);
        cmd_del(args);
        return ":1\r\n";
    }
    // key 必须存在
    check_and_remove_expired(key);
    if (string_kv.find(key) == string_kv.end() && list_kv.find(key) == list_kv.end()) {
        return ":0\r\n";
    }
    expire_map[key] = now_sec() + seconds;
    aof_append("EXPIRE " + key + " " + args[2]);
    return ":1\r\n";
}

// ---------- TTL key ----------
static string cmd_ttl(const vector<string> &args) {
    if (args.size() != 2) return "-ERR wrong number of arguments for 'ttl' command\r\n";
    const string &key = args[1];
    if (check_and_remove_expired(key)) return ":-2\r\n";
    auto it = expire_map.find(key);
    if (it == expire_map.end()) return ":-1\r\n";
    long long remain = it->second - now_sec();
    if (remain <= 0) return ":-2\r\n";
    return ":" + to_string(remain) + "\r\n";
}

// ---------- LPUSH key value [value ...] ----------
static string cmd_lpush(const vector<string> &args) {
    if (args.size() < 3) return "-ERR wrong number of arguments for 'lpush' command\r\n";
    const string &key = args[1];
    check_and_remove_expired(key);
    list<string> &lst = list_kv[key];
    for (size_t i = 2; i < args.size(); i++) {
        lst.push_front(args[i]);
    }
    // AOF 记录
    string cmd = "LPUSH " + key;
    for (size_t i = 2; i < args.size(); i++) cmd += " " + args[i];
    aof_append(cmd);
    return ":" + to_string(lst.size()) + "\r\n";
}

// ---------- RPOP key ----------
static string cmd_rpop(const vector<string> &args) {
    if (args.size() < 2) return "-ERR wrong number of arguments for 'rpop' command\r\n";
    const string &key = args[1];
    if (check_and_remove_expired(key)) return "$-1\r\n";
    auto it = list_kv.find(key);
    if (it == list_kv.end() || it->second.empty()) return "$-1\r\n";
    string val = it->second.back();
    it->second.pop_back();
    if (it->second.empty()) list_kv.erase(it);  // 空列表自动清理
    aof_append("RPOP " + key);
    return "$" + to_string(val.size()) + "\r\n" + val + "\r\n";
}

// ---------- LLEN key ----------
static string cmd_llen(const vector<string> &args) {
    if (args.size() != 2) return "-ERR wrong number of arguments for 'llen' command\r\n";
    const string &key = args[1];
    if (check_and_remove_expired(key)) return ":0\r\n";
    auto it = list_kv.find(key);
    if (it == list_kv.end()) return ":0\r\n";
    return ":" + to_string(it->second.size()) + "\r\n";
}

// ---------- LRANGE key start stop ----------
static string cmd_lrange(const vector<string> &args) {
    if (args.size() != 4) return "-ERR wrong number of arguments for 'lrange' command\r\n";
    const string &key = args[1];
    if (check_and_remove_expired(key)) return "*0\r\n";
    auto it = list_kv.find(key);
    if (it == list_kv.end() || it->second.empty()) return "*0\r\n";

    int start, stop;
    try { start = stoi(args[2]); stop = stoi(args[3]); } catch (...) {
        return "-ERR value is not an integer or out of range\r\n";
    }

    vector<string> elems(it->second.begin(), it->second.end());
    int sz = (int)elems.size();
    if (start < 0) start = sz + start;
    if (stop  < 0) stop  = sz + stop;
    start = max(0, start);
    stop  = min(sz - 1, stop);
    if (start > stop) return "*0\r\n";

    string res = "*" + to_string(stop - start + 1) + "\r\n";
    for (int i = start; i <= stop; i++) {
        res += "$" + to_string(elems[i].size()) + "\r\n" + elems[i] + "\r\n";
    }
    return res;
}

// ---------- INFO ----------
static string cmd_info(const vector<string> &) {
    string res;
    res += "# Server\r\n";
    res += "redis_version:" + VERSION + "\r\n";
    res += "uptime_in_seconds:" + to_string(now_sec() - server_start) + "\r\n";
    res += "total_commands_processed:" + to_string(total_commands) + "\r\n";
    res += "\r\n# Keyspace\r\n";
    res += "string_keys:" + to_string(string_kv.size()) + "\r\n";
    res += "list_keys:" + to_string(list_kv.size()) + "\r\n";
    res += "lru_keys:" + to_string(lru_index.size()) + "\r\n";
    res += "lru_capacity:" + to_string(MAX_CAPACITY) + "\r\n";
    res += "expire_keys:" + to_string(expire_map.size()) + "\r\n";
    return "$" + to_string(res.size()) + "\r\n" + res + "\r\n";
}

// ---------- DBSIZE ----------
static string cmd_dbsize(const vector<string> &) {
    int cnt = (int)(string_kv.size() + list_kv.size());
    return ":" + to_string(cnt) + "\r\n";
}

// ---------- FLUSHALL ----------
static string cmd_flushall(const vector<string> &) {
    string_kv.clear();
    list_kv.clear();
    expire_map.clear();
    lru_clear();
    // 重写 AOF（清空）
    aof_ofs.close();
    aof_ofs.open(AOF_FILE, ios::out | ios::trunc);
    aof_ofs.close();
    aof_ofs.open(AOF_FILE, ios::app | ios::out);
    cout << "[Redis] FLUSHALL executed." << endl;
    return "+OK\r\n";
}

// ---------- BGREWRITEAOF ----------
static string cmd_bgrewriteaof(const vector<string> &) {
    aof_rewrite();
    return "+OK\r\n";
}

// ---------- COMMANDS（列出所有支持的命令） ----------
static string cmd_commands(const vector<string> &) {
    const char *cmds[] = {
        "ping","set","get","del","expire","ttl",
        "lpush","rpop","llen","lrange",
        "info","dbsize","flushall","bgrewriteaof","commands","quit"
    };
    int n = sizeof(cmds) / sizeof(cmds[0]);
    string res = "*" + to_string(n) + "\r\n";
    for (int i = 0; i < n; i++) {
        res += "$" + to_string(strlen(cmds[i])) + "\r\n" + cmds[i] + "\r\n";
    }
    return res;
}

// ====================================================================
// ✋【核心-手打】命令分发路由 —— 面试可能问设计思路
// ====================================================================
static string dispatch_cmd(const vector<string> &args) {
    if (args.empty()) return "-ERR empty command\r\n";
    total_commands++;

    string cmd = to_lower(args[0]);

    if      (cmd == "ping")           return cmd_ping(args);
    else if (cmd == "set")            return cmd_set(args);
    else if (cmd == "get")            return cmd_get(args);
    else if (cmd == "del")            return cmd_del(args);
    else if (cmd == "expire")         return cmd_expire(args);
    else if (cmd == "ttl")            return cmd_ttl(args);
    else if (cmd == "lpush")          return cmd_lpush(args);
    else if (cmd == "rpop")           return cmd_rpop(args);
    else if (cmd == "llen")           return cmd_llen(args);
    else if (cmd == "lrange")         return cmd_lrange(args);
    else if (cmd == "info")           return cmd_info(args);
    else if (cmd == "dbsize")         return cmd_dbsize(args);
    else if (cmd == "flushall")       return cmd_flushall(args);
    else if (cmd == "bgrewriteaof")   return cmd_bgrewriteaof(args);
    else if (cmd == "commands")       return cmd_commands(args);
    else if (cmd == "quit")           return "+OK\r\n";
    else return "-ERR unknown command '" + args[0] + "'\r\n";
}

// ====================================================================
// ✋【核心-手打】epoll 事件循环 + TCP 连接管理
// 面试高频！必须能手写 epoll_create/ctl/wait 的完整流程
// ====================================================================

static int listen_fd  = -1;
static int epoll_fd   = -1;
static volatile bool running = true;

// 信号处理：优雅关闭
static void signal_handler(int sig) {
    cout << "\n[Redis] Received signal " << sig << ", shutting down..." << endl;
    running = false;
}

static void add_fd(int epfd, int fd, uint32_t ev) {
    struct epoll_event e;
    e.events = ev;
    e.data.fd = fd;
    epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &e);
}
static void del_fd(int epfd, int fd) {
    epoll_ctl(epfd, EPOLL_CTL_DEL, fd, nullptr);
}

// ✋【核心-手打】循环 accept（LT 模式标准写法）
static void handle_accept() {
    while (true) {
        struct sockaddr_in addr;
        socklen_t len = sizeof(addr);
        int cfd = accept(listen_fd, (struct sockaddr*)&addr, &len);
        if (cfd == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            perror("accept");
            break;
        }
        set_nonblocking(cfd);
        add_fd(epoll_fd, cfd, EPOLLIN);   // 只关心可读（写直接 send，不注册 EPOLLOUT）

        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
        cout << "[Redis] Connect: " << ip << ":" << ntohs(addr.sin_port) << endl;
    }
}

// ✋【核心-手打】TCP 粘包处理 + 命令逐行解析
static void handle_read(int cfd) {
    char buf[BUFFER_SIZE];
    ssize_t n = read(cfd, buf, sizeof(buf) - 1);

    if (n > 0) {
        buf[n] = '\0';
        string data(buf);

        // 按 \n 分割处理粘包
        size_t pos;
        while ((pos = data.find('\n')) != string::npos) {
            string line = data.substr(0, pos);
            // 去掉 \r
            if (!line.empty() && line.back() == '\r') line.pop_back();

            if (!line.empty()) {
                cout << "[Redis] > " << line << endl;
                vector<string> args = split_cmd(line);
                string resp = dispatch_cmd(args);
                send(cfd, resp.c_str(), resp.size(), MSG_NOSIGNAL);
            }
            data = data.substr(pos + 1);
        }
    } else if (n == 0) {
        // 客户端关闭
        cout << "[Redis] Client disconnected (fd=" << cfd << ")" << endl;
        del_fd(epoll_fd, cfd);
        close(cfd);
    } else {
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            perror("read");
            del_fd(epoll_fd, cfd);
            close(cfd);
        }
    }
}

// ======================== main ========================
// 📋【辅助-可复制】main 函数套路
int main(int argc, char *argv[]) {
    int port = DEFAULT_PORT;
    if (argc > 1) {
        try { port = stoi(argv[1]); } catch (...) {
            cerr << "Invalid port number." << endl;
            return 1;
        }
    }

    // 打印启动 Banner
    cout << "============================================" << endl;
    cout << "   Mini Redis Server v" << VERSION << " (Day12)" << endl;
    cout << "   Support: SET/GET/DEL/EXPIRE/TTL/LPUSH/RPOP" << endl;
    cout << "   LRU eviction + AOF persistence" << endl;
    cout << "============================================" << endl;

    // ---------- 1. 创建监听 socket ----------
    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd == -1) { perror("socket"); return 1; }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(port);

    if (bind(listen_fd, (struct sockaddr*)&addr, sizeof(addr)) == -1) {
        perror("bind");
        close(listen_fd);
        return 1;
    }
    if (listen(listen_fd, SOMAXCONN) == -1) {
        perror("listen");
        close(listen_fd);
        return 1;
    }
    set_nonblocking(listen_fd);

    // ---------- 2. 创建 epoll ----------
    epoll_fd = epoll_create1(0);
    if (epoll_fd == -1) { perror("epoll_create1"); return 1; }
    add_fd(epoll_fd, listen_fd, EPOLLIN);

    // ---------- 3. 注册信号 ----------
    signal(SIGINT,  signal_handler);
    signal(SIGTERM, signal_handler);

    // ---------- 4. 初始化 AOF（加载历史数据） ----------
    aof_ofs.open(AOF_FILE, ios::app | ios::out);
    aof_load();

    cout << "[Redis] Listening on port " << port << endl;
    cout << "[Redis] Ready. Try: nc localhost " << port << endl;

    // ✋【核心-手打】epoll 事件循环
    struct epoll_event events[MAX_EVENTS];
    while (running) {
        // 带超时的 epoll_wait，超时用于定期删除
        int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, PERIODIC_MS);
        if (nfds == -1) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            int fd = events[i].data.fd;
            if (fd == listen_fd) {
                handle_accept();
            } else if (events[i].events & EPOLLIN) {
                handle_read(fd);
            }
        }

        // 定期删除过期 key
        periodic_expire_scan();
    }

    // ---------- 5. 优雅关闭 ----------
    cout << "[Redis] Shutting down..." << endl;
    aof_ofs.flush();
    aof_ofs.close();
    lru_clear();
    close(listen_fd);
    close(epoll_fd);
    cout << "[Redis] Goodbye!" << endl;
    return 0;
}
