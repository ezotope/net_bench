#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/ip.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#include <type_traits>
#include <vector>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

#define LIKELY(x)   __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)

namespace {

constexpr uint32_t BENCH_MAGIC      = 0x4E425257U;
constexpr uint8_t  PROTO_BENCH      = 253;
constexpr size_t   MAX_NODES        = 16;
constexpr size_t   MIN_PAYLOAD_SIZE = 128;
constexpr size_t   DEFAULT_PAYLOAD  = 2048;
constexpr size_t   MAX_PAYLOAD_SIZE = 8192;
constexpr size_t   WARMUP_DEFAULT   = 500;
constexpr size_t   ITERS_DEFAULT    = 20000;
constexpr uint64_t START_VALUE      = 100;
constexpr uint8_t  FLAG_WARMUP      = 0x01;

struct __attribute__((packed)) PacketHeader {
    uint32_t magic;
    uint32_t session_id;
    uint64_t seq;
    uint64_t value;
    uint32_t checksum;
    uint8_t  num_nodes;
    uint8_t  src_node;
    uint8_t  next_node;
    uint8_t  flags;
    uint32_t peer_ips[MAX_NODES];
};

static_assert(sizeof(PacketHeader) <= MIN_PAYLOAD_SIZE, "Header exceeds MIN_PAYLOAD_SIZE");
static_assert(std::is_trivially_copyable<PacketHeader>::value, "PacketHeader must be trivially copyable");

volatile sig_atomic_t g_stop_requested = 0;

void handle_signal(int) {
    g_stop_requested = 1;
}

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    _mm_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#else
    asm volatile("" ::: "memory");
#endif
}

inline uint64_t now_ns() noexcept {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
           static_cast<uint64_t>(ts.tv_nsec);
}

void pin_to_core(int core_id) noexcept {
    const long nprocs = ::sysconf(_SC_NPROCESSORS_ONLN);
    if (nprocs <= 0) return;
    if (core_id < 0 || core_id >= nprocs) {
        core_id = 0;
    }
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    if (sched_setaffinity(0, sizeof(cpu_set_t), &cpuset) != 0) {
        std::perror("sched_setaffinity");
    }
}

void enable_realtime_priority() noexcept {
    const int cur_policy = ::sched_getscheduler(0);
    struct sched_param cur_sp {};
    if (cur_policy == SCHED_FIFO && ::sched_getparam(0, &cur_sp) == 0 && cur_sp.sched_priority >= 50) {
        return;
    }
    const int max_prio = ::sched_get_priority_max(SCHED_FIFO);
    struct sched_param sp {};
    sp.sched_priority = (max_prio > 0) ? std::min(max_prio, 99) : 50;
    if (sched_setscheduler(0, SCHED_FIFO, &sp) != 0) {
        std::fprintf(stderr, "[WARN] SCHED_FIFO не применён: %s\n", std::strerror(errno));
    }
}

inline uint32_t compute_payload_hash(const uint8_t* buf, size_t payload_size, uint64_t seq, uint64_t value) noexcept {
    uint64_t acc = seq ^ (value * 0x9E3779B97F4A7C15ULL);
    const size_t offset = sizeof(PacketHeader);
    const uint8_t* data = buf + offset;
    const size_t len = payload_size - offset;

    size_t i = 0;
    for (; i + 8 <= len; i += 8) {
        uint64_t w;
        std::memcpy(&w, data + i, sizeof(w));
        acc ^= w;
    }
    for (; i < len; ++i) {
        acc ^= static_cast<uint64_t>(data[i]) << ((i & 7U) * 8U);
    }
    return static_cast<uint32_t>(acc ^ (acc >> 32));
}

int create_raw_socket() {
    int sock = ::socket(AF_INET, SOCK_RAW, PROTO_BENCH);
    if (sock < 0) {
        std::perror("socket(AF_INET, SOCK_RAW)");
        std::exit(EXIT_FAILURE);
    }

    const int buf_sz = 16 * 1024 * 1024;
    ::setsockopt(sock, SOL_SOCKET, SO_RCVBUF, &buf_sz, sizeof(buf_sz));
    ::setsockopt(sock, SOL_SOCKET, SO_SNDBUF, &buf_sz, sizeof(buf_sz));

#ifdef SO_BUSY_POLL
    const int busy_poll = 50;
    ::setsockopt(sock, SOL_SOCKET, SO_BUSY_POLL, &busy_poll, sizeof(busy_poll));
#endif
#ifdef SO_PREFER_BUSY_POLL
    const int prefer_busy = 1;
    ::setsockopt(sock, SOL_SOCKET, SO_PREFER_BUSY_POLL, &prefer_busy, sizeof(prefer_busy));
#endif

    const int prio = 6;
    ::setsockopt(sock, SOL_SOCKET, SO_PRIORITY, &prio, sizeof(prio));

    const int tos = IPTOS_LOWDELAY;
    ::setsockopt(sock, IPPROTO_IP, IP_TOS, &tos, sizeof(tos));

    return sock;
}

// ============================================================
// Выделенные функции приёма и передачи пакетов (п. 1 задания 3)
// ============================================================
inline ssize_t receive_packet(int sock, uint8_t* rx_buf, size_t buf_size) noexcept {
    return ::recvfrom(sock, rx_buf, buf_size, MSG_DONTWAIT, nullptr, nullptr);
}

inline int send_packets(int sock, struct mmsghdr* msgs, unsigned int count) noexcept {
    return ::sendmmsg(sock, msgs, count, 0);
}

uint32_t detect_local_ip_for_peer(uint32_t peer_ip_be) noexcept {
    int tmp = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (tmp < 0) return 0;

    sockaddr_in dst {};
    dst.sin_family = AF_INET;
    dst.sin_addr.s_addr = peer_ip_be;
    dst.sin_port = htons(9);

    uint32_t result = 0;
    if (::connect(tmp, reinterpret_cast<const sockaddr*>(&dst), sizeof(dst)) == 0) {
        sockaddr_in local {};
        socklen_t len = sizeof(local);
        if (::getsockname(tmp, reinterpret_cast<sockaddr*>(&local), &len) == 0) {
            result = local.sin_addr.s_addr;
        }
    }
    ::close(tmp);
    return result;
}

inline const PacketHeader* extract_packet(const uint8_t* rx_buf, ssize_t rx_len,
                                          size_t expected_payload_size) noexcept {
    if (UNLIKELY(rx_len < static_cast<ssize_t>(sizeof(struct iphdr)))) {
        return nullptr;
    }
    const auto* iph = reinterpret_cast<const struct iphdr*>(rx_buf);
    if (UNLIKELY(iph->version != 4)) {
        return nullptr;
    }
    const size_t ip_len = static_cast<size_t>(iph->ihl) * 4;
    if (UNLIKELY(ip_len < sizeof(struct iphdr) ||
                 rx_len < static_cast<ssize_t>(ip_len + expected_payload_size))) {
        return nullptr;
    }
    const auto* hdr = reinterpret_cast<const PacketHeader*>(rx_buf + ip_len);
    if (UNLIKELY(hdr->magic != BENCH_MAGIC)) {
        return nullptr;
    }
    return hdr;
}

bool parse_duration_ns(const char* str, uint64_t& out_ns) {
    if (!str || *str == '\0') return false;
    char* end = nullptr;
    double val = std::strtod(str, &end);
    if (end == str || val < 0.0) return false;

    while (*end && std::isspace(static_cast<unsigned char>(*end))) ++end;

    double mult_ns = 1e9;
    if (*end == '\0' || std::strcmp(end, "s") == 0 || std::strcmp(end, "sec") == 0) {
        mult_ns = 1e9;
    } else if (std::strcmp(end, "ms") == 0) {
        mult_ns = 1e6;
    } else if (std::strcmp(end, "us") == 0) {
        mult_ns = 1e3;
    } else if (std::strcmp(end, "m") == 0 || std::strcmp(end, "min") == 0) {
        mult_ns = 60.0 * 1e9;
    } else if (std::strcmp(end, "h") == 0) {
        mult_ns = 3600.0 * 1e9;
    } else {
        return false;
    }

    out_ns = static_cast<uint64_t>(val * mult_ns);
    return true;
}

struct Config {
    enum class Mode { NONE, NODE, RUN };
    Mode mode = Mode::NONE;
    uint32_t node_id = 2;
    std::vector<std::string> peer_ips;
    size_t payload_size = DEFAULT_PAYLOAD;
    size_t warmup_iters = WARMUP_DEFAULT;
    size_t iters = ITERS_DEFAULT;
    bool has_iters = false;
    bool has_time = false;
    uint64_t duration_ns = 0;
    uint64_t timeout_ms = 50;
    int core_id = 0;
    std::string csv_file;
    bool write_csv = true;
};

// ============================================================
// Выделенные функции загрузки конфигурации (п. 1 задания 3)
// ============================================================
std::string trim_copy(const std::string& value) {
    const size_t first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) return {};
    const size_t last = value.find_last_not_of(" \t\r\n");
    return value.substr(first, last - first + 1);
}

bool parse_size_value(const std::string& text, size_t& out) {
    if (text.empty()) return false;
    for (unsigned char c : text) if (!std::isdigit(c)) return false;
    errno = 0;
    char* end = nullptr;
    const unsigned long long value = std::strtoull(text.c_str(), &end, 10);
    if (errno == ERANGE || end == text.c_str() || *end != '\0' ||
        value > static_cast<unsigned long long>(std::numeric_limits<size_t>::max())) return false;
    out = static_cast<size_t>(value);
    return true;
}

bool parse_config_text(const std::string& contents, Config& cfg, std::string& error) {
    if (contents.size() > 65536) {
        error = "конфигурационный файл превышает 65536 байт";
        return false;
    }

    std::istringstream input(contents);
    std::string line;
    size_t line_number = 0;
    while (std::getline(input, line)) {
        ++line_number;
        line = trim_copy(line);
        if (line.empty() || line[0] == '#' || line[0] == ';') continue;
        const size_t equal = line.find('=');
        if (equal == std::string::npos) {
            error = "строка " + std::to_string(line_number) + ": ожидался параметр key=value";
            return false;
        }
        const std::string key = trim_copy(line.substr(0, equal));
        const std::string value = trim_copy(line.substr(equal + 1));
        if (key.empty() || value.empty()) {
            error = "строка " + std::to_string(line_number) + ": пустой ключ или значение";
            return false;
        }

        size_t number = 0;
        if (key == "payload_size") {
            if (!parse_size_value(value, number) || number < MIN_PAYLOAD_SIZE || number > MAX_PAYLOAD_SIZE) {
                error = "payload_size должен быть числом от 128 до 8192"; return false;
            }
            cfg.payload_size = number;
        } else if (key == "warmup_iters") {
            if (!parse_size_value(value, number) || number > 100000000) {
                error = "некорректный warmup_iters"; return false;
            }
            cfg.warmup_iters = number;
        } else if (key == "iters") {
            if (!parse_size_value(value, number) || number == 0 || number > 1000000000ULL) {
                error = "iters должен быть числом от 1 до 1000000000"; return false;
            }
            cfg.iters = number;
            cfg.has_iters = true;
            cfg.has_time = false;
        } else if (key == "timeout_ms") {
            if (!parse_size_value(value, number) || number == 0 || number > 3600000) {
                error = "timeout_ms должен быть числом от 1 до 3600000"; return false;
            }
            cfg.timeout_ms = static_cast<uint64_t>(number);
        } else if (key == "core_id") {
            if (!parse_size_value(value, number) || number > 65535) {
                error = "core_id должен быть неотрицательным числом до 65535"; return false;
            }
            cfg.core_id = static_cast<int>(number);
        } else if (key == "write_csv") {
            if (value == "true") cfg.write_csv = true;
            else if (value == "false") cfg.write_csv = false;
            else { error = "write_csv принимает только true или false"; return false; }
        } else if (key == "csv_file") {
            if (value.size() > 4096) { error = "csv_file слишком длинный"; return false; }
            cfg.csv_file = value;
        } else if (key == "time") {
            if (!parse_duration_ns(value.c_str(), cfg.duration_ns) || cfg.duration_ns == 0) {
                error = "некорректное значение time (например 10s, 500ms)"; return false;
            }
            cfg.has_time = true;
            cfg.has_iters = false;
        } else {
            error = "строка " + std::to_string(line_number) + ": неизвестный параметр '" + key + "'";
            return false;
        }
    }
    return true;
}

bool load_config_file(const char* path, Config& cfg) {
    std::ifstream file(path, std::ios::binary);
    if (!file) {
        std::fprintf(stderr, "Не удалось открыть конфигурационный файл: %s\n", path);
        return false;
    }
    std::ostringstream contents;
    contents << file.rdbuf();
    if (file.bad()) {
        std::fprintf(stderr, "Ошибка чтения конфигурационного файла: %s\n", path);
        return false;
    }
    std::string error;
    if (!parse_config_text(contents.str(), cfg, error)) {
        std::fprintf(stderr, "Ошибка конфигурации: %s\n", error.c_str());
        return false;
    }
    std::printf("[CONFIG] Загружен файл: %s\n", path);
    return true;
}

// ============================================================
// Функция, приводящая к падению (SIGSEGV) для анализа core в GDB
// ============================================================
void trigger_memory_error() {
    const long page_size = ::sysconf(_SC_PAGESIZE);
    if (page_size <= 0) {
        std::fprintf(stderr, "Не удалось определить размер страницы памяти\n");
        std::exit(EXIT_FAILURE);
    }
    void* region = ::mmap(nullptr, static_cast<size_t>(page_size) * 2,
                          PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (region == MAP_FAILED) {
        std::perror("mmap");
        std::exit(EXIT_FAILURE);
    }
    if (::mprotect(static_cast<uint8_t*>(region) + page_size,
                   static_cast<size_t>(page_size), PROT_NONE) != 0) {
        std::perror("mprotect");
        ::munmap(region, static_cast<size_t>(page_size) * 2);
        std::exit(EXIT_FAILURE);
    }
    std::fprintf(stderr, "[CRASH TEST] Запись за границу выделенной области памяти (SIGSEGV)...\n");
    volatile uint8_t* test_buffer = static_cast<volatile uint8_t*>(region);
    test_buffer[page_size] = 0xAA;
    ::munmap(region, static_cast<size_t>(page_size) * 2);
}

void print_usage(const char* prog) {
    std::printf(
        "Использование (C++ / IP RAW, протокол %u):\n"
        "  sudo %s node <NODE_ID> [-c <CORE>] [-s <BYTES>]\n"
        "  sudo %s run <IP2> [IP3 ...] [-n <ITERS> | -t <TIME>] [-s <BYTES>] [--csv <FILE>]\n"
        "  sudo %s run2 <IP2> [iters] [опции]\n"
        "  sudo %s run3 <IP2> <IP3> [iters] [опции]\n"
        "  Добавить --config <FILE> для чтения настроек\n"
        "  --check-config <FILE>: проверить конфиг и выйти (для фаззинга через zzuf)\n"
        "  --crash-test: отдельный тест выхода за границу памяти (core dump)\n",
        PROTO_BENCH, prog, prog, prog, prog
    );
}

bool is_uint(const char* s) {
    if (!s || *s == '\0') return false;
    for (const char* p = s; *p; ++p) {
        if (!std::isdigit(static_cast<unsigned char>(*p))) return false;
    }
    return true;
}

bool parse_args(int argc, char* argv[], Config& cfg) {
    if (argc < 2) return false;

    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--config") == 0) {
            if (i + 1 >= argc || !load_config_file(argv[i + 1], cfg)) return false;
            ++i;
        }
    }

    int idx = 1;
    if (std::strcmp(argv[idx], "node") == 0) {
        cfg.mode = Config::Mode::NODE;
        ++idx;
        if (idx < argc && argv[idx][0] != '-') {
            cfg.node_id = static_cast<uint32_t>(std::atoi(argv[idx++]));
        }
        if (cfg.node_id < 2 || cfg.node_id > MAX_NODES) return false;
    } else if (std::strcmp(argv[idx], "run") == 0 ||
               std::strcmp(argv[idx], "run2") == 0 ||
               std::strcmp(argv[idx], "run3") == 0) {
        const char* cmd = argv[idx++];
        cfg.mode = Config::Mode::RUN;

        while (idx < argc && argv[idx][0] != '-') {
            if (is_uint(argv[idx])) {
                cfg.iters = static_cast<size_t>(std::strtoull(argv[idx++], nullptr, 10));
                cfg.has_iters = true;
                break;
            }
            cfg.peer_ips.emplace_back(argv[idx++]);
        }

        if (std::strcmp(cmd, "run2") == 0 && cfg.peer_ips.size() != 1) return false;
        if (std::strcmp(cmd, "run3") == 0 && cfg.peer_ips.size() != 2) return false;
        if (cfg.peer_ips.empty() || cfg.peer_ips.size() >= MAX_NODES) return false;
    } else {
        return false;
    }

    while (idx < argc) {
        const char* arg = argv[idx];
        auto need_val = [&](const char* opt) -> const char* {
            if (idx + 1 >= argc) {
                std::fprintf(stderr, "Опция %s требует значение\n", opt);
                std::exit(EXIT_FAILURE);
            }
            return argv[++idx];
        };

        if (std::strcmp(arg, "--config") == 0) {
            ++idx;
        } else if (std::strcmp(arg, "-n") == 0 || std::strcmp(arg, "--iters") == 0) {
            cfg.iters = static_cast<size_t>(std::strtoull(need_val(arg), nullptr, 10));
            cfg.has_iters = true;
            cfg.has_time = false;
        } else if (std::strcmp(arg, "-t") == 0 || std::strcmp(arg, "--time") == 0) {
            const char* dur = need_val(arg);
            if (!parse_duration_ns(dur, cfg.duration_ns) || cfg.duration_ns == 0) return false;
            cfg.has_time = true;
            cfg.has_iters = false;
        } else if (std::strcmp(arg, "-s") == 0 || std::strcmp(arg, "--size") == 0) {
            cfg.payload_size = static_cast<size_t>(std::strtoull(need_val(arg), nullptr, 10));
            if (cfg.payload_size < MIN_PAYLOAD_SIZE || cfg.payload_size > MAX_PAYLOAD_SIZE) return false;
        } else if (std::strcmp(arg, "-w") == 0 || std::strcmp(arg, "--warmup") == 0) {
            cfg.warmup_iters = static_cast<size_t>(std::strtoull(need_val(arg), nullptr, 10));
        } else if (std::strcmp(arg, "-c") == 0 || std::strcmp(arg, "--core") == 0) {
            cfg.core_id = std::atoi(need_val(arg));
        } else if (std::strcmp(arg, "--timeout") == 0) {
            cfg.timeout_ms = static_cast<uint64_t>(std::strtoull(need_val(arg), nullptr, 10));
        } else if (std::strcmp(arg, "--csv") == 0) {
            cfg.csv_file = need_val(arg);
        } else if (std::strcmp(arg, "--no-csv") == 0) {
            cfg.write_csv = false;
        } else {
            return false;
        }
        ++idx;
    }

    if (cfg.mode == Config::Mode::RUN && cfg.csv_file.empty()) {
        cfg.csv_file = "cycles_" + std::to_string(cfg.peer_ips.size() + 1) + "pc.csv";
    }
    return true;
}

void run_responder(const Config& cfg) {
    const int sock = create_raw_socket();
    const uint8_t my_id = static_cast<uint8_t>(cfg.node_id);
    ::mlockall(MCL_CURRENT | MCL_FUTURE);

    std::printf("[NODE %u] RAW IP proto=%u | core=%d\n", my_id, PROTO_BENCH, cfg.core_id);

    alignas(64) uint8_t rx_buf[64 + MAX_PAYLOAD_SIZE] {};
    sockaddr_in dest_addrs[MAX_NODES] {};
    struct iovec tx_iov {};
    struct mmsghdr send_msgs[MAX_NODES] {};

    uint32_t cached_session = 0;
    uint64_t last_seq = 0;
    uint8_t  cached_num_nodes = 0;
    int      num_send_peers = 0;

    auto rebuild_peers = [&](const PacketHeader* hdr, uint32_t ip_src_be) {
        cached_session = hdr->session_id;
        cached_num_nodes = hdr->num_nodes;
        last_seq = 0;
        num_send_peers = 0;

        for (uint8_t n = 1; n <= cached_num_nodes; ++n) {
            if (n == my_id) continue;
            uint32_t ip = hdr->peer_ips[n - 1];
            if (n == 1 && ip == 0) ip = ip_src_be;
            if (ip == 0) continue;

            dest_addrs[num_send_peers] = {};
            dest_addrs[num_send_peers].sin_family = AF_INET;
            dest_addrs[num_send_peers].sin_addr.s_addr = ip;

            send_msgs[num_send_peers] = {};
            send_msgs[num_send_peers].msg_hdr.msg_name = &dest_addrs[num_send_peers];
            send_msgs[num_send_peers].msg_hdr.msg_namelen = sizeof(sockaddr_in);
            send_msgs[num_send_peers].msg_hdr.msg_iov = &tx_iov;
            send_msgs[num_send_peers].msg_hdr.msg_iovlen = 1;
            ++num_send_peers;
        }
    };

    while (!g_stop_requested) {
        const ssize_t n = receive_packet(sock, rx_buf, sizeof(rx_buf));
        if (n > 0) {
            if (UNLIKELY(n < static_cast<ssize_t>(sizeof(struct iphdr)))) continue;
            const auto* iph = reinterpret_cast<const struct iphdr*>(rx_buf);
            if (UNLIKELY(iph->version != 4)) continue;

            const size_t ip_len = static_cast<size_t>(iph->ihl) * 4;
            if (UNLIKELY(ip_len < sizeof(struct iphdr) ||
                         n < static_cast<ssize_t>(ip_len + sizeof(PacketHeader)))) {
                continue;
            }

            const size_t pkt_len = static_cast<size_t>(n) - ip_len;
            auto* hdr = reinterpret_cast<PacketHeader*>(rx_buf + ip_len);
            if (UNLIKELY(hdr->magic != BENCH_MAGIC)) continue;
            if (UNLIKELY(hdr->num_nodes < 2 || hdr->num_nodes > MAX_NODES)) continue;

            if (UNLIKELY(hdr->session_id != cached_session || hdr->num_nodes != cached_num_nodes)) {
                rebuild_peers(hdr, iph->saddr);
            }
            if (hdr->next_node != my_id) continue;
            if (UNLIKELY(hdr->seq <= last_seq)) continue;
            last_seq = hdr->seq;

            hdr->value += 1;
            uint8_t* pkt_ptr = rx_buf + ip_len;
            if (pkt_len > sizeof(PacketHeader)) {
                pkt_ptr[sizeof(PacketHeader)] ^= static_cast<uint8_t>(hdr->value);
            }
            hdr->checksum = compute_payload_hash(pkt_ptr, pkt_len, hdr->seq, hdr->value);
            hdr->src_node = my_id;
            hdr->next_node = (my_id == hdr->num_nodes) ? 1 : static_cast<uint8_t>(my_id + 1);

            if (LIKELY(num_send_peers > 0)) {
                tx_iov.iov_base = pkt_ptr;
                tx_iov.iov_len = pkt_len;
                send_packets(sock, send_msgs, static_cast<unsigned int>(num_send_peers));
            }
        } else if (UNLIKELY(errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
            std::perror("recvfrom");
            break;
        } else {
            cpu_relax();
        }
    }

    ::close(sock);
}

void write_csv_logs(const std::string& path, const std::vector<double>& times_us) {
    FILE* fp = std::fopen(path.c_str(), "w");
    if (!fp) {
        std::perror("fopen(csv)");
        return;
    }
    static char io_buf[1 << 20];
    std::setvbuf(fp, io_buf, _IOFBF, sizeof(io_buf));
    std::fprintf(fp, "cycle,time_us\n");
    for (size_t i = 0; i < times_us.size(); ++i) {
        std::fprintf(fp, "%zu,%.3f\n", i + 1, times_us[i]);
    }
    std::fflush(fp);
    std::fclose(fp);
}

void run_coordinator(const Config& cfg) {
    const int sock = create_raw_socket();
    const size_t num_peers = cfg.peer_ips.size();
    const uint8_t num_nodes = static_cast<uint8_t>(num_peers + 1);

    std::vector<sockaddr_in> peers(num_peers);
    for (size_t p = 0; p < num_peers; ++p) {
        peers[p].sin_family = AF_INET;
        peers[p].sin_port = 0;
        if (::inet_pton(AF_INET, cfg.peer_ips[p].c_str(), &peers[p].sin_addr) <= 0) {
            std::fprintf(stderr, "Неверный IP: %s\n", cfg.peer_ips[p].c_str());
            ::close(sock);
            std::exit(EXIT_FAILURE);
        }
    }

    const uint32_t my_ip_be = detect_local_ip_for_peer(peers[0].sin_addr.s_addr);

    alignas(64) uint8_t tx_buf[MAX_PAYLOAD_SIZE] {};
    alignas(64) uint8_t rx_buf[64 + MAX_PAYLOAD_SIZE] {};
    std::memset(tx_buf + sizeof(PacketHeader), 0x5A, cfg.payload_size - sizeof(PacketHeader));

    auto* tx_hdr = reinterpret_cast<PacketHeader*>(tx_buf);
    const uint32_t session_id = static_cast<uint32_t>(now_ns() ^ static_cast<uint64_t>(::getpid()));

    tx_hdr->magic = BENCH_MAGIC;
    tx_hdr->session_id = session_id;
    tx_hdr->num_nodes = num_nodes;
    tx_hdr->peer_ips[0] = my_ip_be;
    for (size_t p = 0; p < num_peers; ++p) {
        tx_hdr->peer_ips[p + 1] = peers[p].sin_addr.s_addr;
    }

    struct iovec tx_iov {};
    tx_iov.iov_base = tx_buf;
    tx_iov.iov_len = cfg.payload_size;

    std::vector<struct mmsghdr> send_msgs(num_peers);
    for (size_t p = 0; p < num_peers; ++p) {
        send_msgs[p].msg_hdr.msg_name = &peers[p];
        send_msgs[p].msg_hdr.msg_namelen = sizeof(sockaddr_in);
        send_msgs[p].msg_hdr.msg_iov = &tx_iov;
        send_msgs[p].msg_hdr.msg_iovlen = 1;
    }

    std::vector<double> times_us;
    if (cfg.write_csv) {
        if (cfg.has_iters && !cfg.has_time) {
            times_us.reserve(cfg.iters);
        } else if (cfg.has_time) {
            const double est = (static_cast<double>(cfg.duration_ns) / 1e9) * 3800.0;
            if (est > 0 && est < 20000000.0) {
                times_us.reserve(static_cast<size_t>(est));
            }
        }
    }

    ::mlockall(MCL_CURRENT | MCL_FUTURE);

    std::printf("[COORDINATOR] proto=%u | nodes=%u | pkt=%zu B | warmup=%zu | csv=%s\n",
                PROTO_BENCH, num_nodes, cfg.payload_size, cfg.warmup_iters,
                cfg.write_csv ? cfg.csv_file.c_str() : "OFF");

    const uint64_t timeout_ns = cfg.timeout_ms * 1000000ULL;
    uint64_t seq_counter = 0;

    auto wait_cycle_return = [&](uint64_t expected_seq, uint64_t t_start,
                                 uint64_t& out_end_ns, uint64_t& out_value) -> bool {
        uint32_t spin = 0;
        while (!g_stop_requested) {
            const ssize_t r = receive_packet(sock, rx_buf, sizeof(rx_buf));
            if (r > 0) {
                const PacketHeader* rx_hdr = extract_packet(rx_buf, r, cfg.payload_size);
                if (rx_hdr &&
                    rx_hdr->session_id == session_id &&
                    rx_hdr->seq == expected_seq &&
                    rx_hdr->next_node == 1) {
                    out_end_ns = now_ns();
                    out_value = rx_hdr->value;
                    return true;
                }
            } else if (UNLIKELY(errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
                return false;
            } else {
                if ((++spin & 63U) == 0U && (now_ns() - t_start) >= timeout_ns) {
                    return false;
                }
                cpu_relax();
            }
        }
        return false;
    };

    for (size_t i = 0; i < cfg.warmup_iters && !g_stop_requested; ++i) {
        tx_hdr->seq = ++seq_counter;
        tx_hdr->src_node = 1;
        tx_hdr->next_node = 2;
        tx_hdr->value = START_VALUE;
        tx_hdr->flags = FLAG_WARMUP;
        tx_hdr->checksum = compute_payload_hash(tx_buf, cfg.payload_size, tx_hdr->seq, tx_hdr->value);

        const uint64_t t_start = now_ns();
        send_packets(sock, send_msgs.data(), static_cast<unsigned int>(num_peers));
        uint64_t t_end = 0, rx_val = 0;
        (void)wait_cycle_return(tx_hdr->seq, t_start, t_end, rx_val);
    }

    const uint64_t bench_start_ns = now_ns();
    const uint64_t bench_deadline_ns = cfg.has_time ? (bench_start_ns + cfg.duration_ns) : 0;
    const uint64_t expected_final_value = START_VALUE + (num_nodes - 1);

    size_t attempted_cycles = 0;
    size_t ok_cycles = 0;
    size_t value_errors = 0;
    size_t over_200 = 0;
    double sum_us = 0.0;
    double min_us = std::numeric_limits<double>::max();
    double max_us = 0.0;
    uint64_t last_rx_value = 0;
    uint64_t last_progress_ns = bench_start_ns;

    while (!g_stop_requested) {
        if ((cfg.has_iters || !cfg.has_time) && attempted_cycles >= cfg.iters) break;
        const uint64_t loop_now = now_ns();
        if (cfg.has_time && loop_now >= bench_deadline_ns) break;

        if (cfg.has_time && UNLIKELY((loop_now - last_progress_ns) >= 5000000000ULL)) {
            last_progress_ns = loop_now;
            const double elapsed_s = static_cast<double>(loop_now - bench_start_ns) / 1e9;
            std::printf("\r[PROGRESS] %.0f/%.0f s | ok=%zu | val=%llu   ",
                        elapsed_s, static_cast<double>(cfg.duration_ns) / 1e9,
                        ok_cycles, static_cast<unsigned long long>(last_rx_value));
            std::fflush(stdout);
        }

        ++attempted_cycles;
        tx_hdr->seq = ++seq_counter;
        tx_hdr->src_node = 1;
        tx_hdr->next_node = 2;
        tx_hdr->value = START_VALUE;
        tx_hdr->flags = 0;
        tx_hdr->checksum = compute_payload_hash(tx_buf, cfg.payload_size, tx_hdr->seq, tx_hdr->value);

        const uint64_t t_start = now_ns();
        send_packets(sock, send_msgs.data(), static_cast<unsigned int>(num_peers));

        uint64_t t_end = 0;
        uint64_t rx_val = 0;
        if (LIKELY(wait_cycle_return(tx_hdr->seq, t_start, t_end, rx_val))) {
            const double dt_us = static_cast<double>(t_end - t_start) / 1000.0;
            ++ok_cycles;
            last_rx_value = rx_val;
            if (UNLIKELY(rx_val != expected_final_value)) ++value_errors;

            sum_us += dt_us;
            if (dt_us < min_us) min_us = dt_us;
            if (dt_us > max_us) max_us = dt_us;
            if (dt_us > 200.0) ++over_200;

            if (cfg.write_csv) {
                times_us.push_back(dt_us);
            }
        }
    }

    const uint64_t bench_end_ns = now_ns();
    const double total_sec = static_cast<double>(bench_end_ns - bench_start_ns) / 1e9;

    if (cfg.write_csv && !times_us.empty()) {
        write_csv_logs(cfg.csv_file, times_us);
    }

    if (ok_cycles > 0) {
        const double avg_us = sum_us / static_cast<double>(ok_cycles);
        const double rate = (total_sec > 0.0) ? (static_cast<double>(ok_cycles) / total_sec) : 0.0;

        std::printf("\n============================================================\n");
        std::printf(" Result (Циклов: %zu / %zu)\n", ok_cycles, attempted_cycles);
        std::printf("------------------------------------------------------------\n");
        std::printf(" Мин. время : %7.2f мкс\n", min_us);
        std::printf(" Среднее    : %7.2f мкс\n", avg_us);
        std::printf(" Макс. время: %7.2f мкс\n", max_us);
        std::printf(" Выбросов > 200 мкс: %zu\n", over_200);
        std::printf(" Длительность: %.2f с | Скорость: %.1f цикл/с\n", total_sec, rate);
        std::printf(" Значение (100 -> %llu): последнее=%llu | ошибок=%zu\n",
                    static_cast<unsigned long long>(expected_final_value),
                    static_cast<unsigned long long>(last_rx_value),
                    value_errors);
        if (cfg.write_csv) {
            std::printf(" CSV сохранен в: %s (%zu записей)\n", cfg.csv_file.c_str(), times_us.size());
        }
        std::printf("============================================================\n\n");
    } else {
        std::printf("\n[ERROR] 0 успешных циклов из %zu\n\n", attempted_cycles);
    }

    ::close(sock);
}

} // namespace

int main(int argc, char* argv[]) {
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--crash-test") == 0) {
            trigger_memory_error();
            return 0;
        }
        if (std::strcmp(argv[i], "--check-config") == 0) {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "Опция --check-config требует путь к файлу\n");
                return 1;
            }
            Config cfg;
            if (!load_config_file(argv[i + 1], cfg)) {
                return 1;
            }
            std::printf("[CHECK] OK: payload_size=%zu iters=%zu warmup=%zu timeout_ms=%llu core_id=%d\n",
                        cfg.payload_size, cfg.iters, cfg.warmup_iters,
                        static_cast<unsigned long long>(cfg.timeout_ms), cfg.core_id);
            return 0;
        }
    }

    Config cfg;
    if (!parse_args(argc, argv, cfg)) {
        print_usage(argv[0]);
        return 1;
    }

    struct sigaction sa {};
    sa.sa_handler = handle_signal;
    ::sigemptyset(&sa.sa_mask);
    ::sigaction(SIGINT, &sa, nullptr);
    ::sigaction(SIGTERM, &sa, nullptr);

    pin_to_core(cfg.core_id);
    enable_realtime_priority();

    if (cfg.mode == Config::Mode::NODE) {
        run_responder(cfg);
    } else {
        run_coordinator(cfg);
    }

    return 0;
}
