#ifndef LOGGING_H
#define LOGGING_H

#include <stdio.h>
#include <string.h>
#include <stdarg.h>
#include <time.h>
#include <stdlib.h>
#include <unistd.h>

// --- LOGGING HELPERS (timestamped) ---
// Format: [YYYY-MM-DD HH:MM:SS] [COMP] message...
static inline void _get_ts(char* buf, size_t n) {
    if (!buf || n == 0) return;
    time_t now = time(NULL);
    struct tm tmv;
#if defined(_WIN32)
    localtime_s(&tmv, &now);
#else
    localtime_r(&now, &tmv);
#endif
    strftime(buf, n, "%Y-%m-%d %H:%M:%S", &tmv);
}

// Append a single line to a component-specific log file (best-effort)
static inline void _append_log_file(const char* comp, const char* line) {
    const char* fname = NULL;
    if (comp && strcmp(comp, "NM") == 0) fname = "nm.log";
    else if (comp && strcmp(comp, "SS") == 0) fname = "ss.log";
    else fname = "client.log";
    FILE* lf = fopen(fname, "a");
    if (!lf) return;
    fputs(line, lf);
    // Ensure newline termination for file readability
    size_t L = strlen(line);
    if (L == 0 || line[L-1] != '\n') fputc('\n', lf);
    fclose(lf);
}

static inline void log_info_comp(const char* comp, const char* fmt, ...) {
    char ts[24]; _get_ts(ts, sizeof(ts));
    char msg[8192];
    va_list ap; va_start(ap, fmt);
    vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    // Console
    printf("[%s] [%s] %s", ts, comp ? comp : "?", msg);
    // Record
    char line[9000];
    snprintf(line, sizeof(line), "[%s] [%s] %s", ts, comp ? comp : "?", msg);
    _append_log_file(comp ? comp : "?", line);
}

static inline void log_err_comp(const char* comp, const char* fmt, ...) {
    char ts[24]; _get_ts(ts, sizeof(ts));
    char msg[8192];
    va_list ap; va_start(ap, fmt);
    vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    // Console (stderr)
    fprintf(stderr, "[%s] [%s] %s", ts, comp ? comp : "?", msg);
    // Record
    char line[9000];
    snprintf(line, sizeof(line), "[%s] [%s] %s", ts, comp ? comp : "?", msg);
    _append_log_file(comp ? comp : "?", line);
}

#define LOG_INFO_C(COMP, fmt, ...) do { \
    log_info_comp(COMP, fmt, ##__VA_ARGS__); \
} while(0)

#define LOG_ERR_C(COMP, fmt, ...) do { \
    log_err_comp(COMP, fmt, ##__VA_ARGS__); \
} while(0)

#define LOG_NM(fmt, ...)      LOG_INFO_C("NM", fmt, ##__VA_ARGS__)
#define LOGE_NM(fmt, ...)     LOG_ERR_C("NM", fmt, ##__VA_ARGS__)
#define LOG_SS(fmt, ...)      LOG_INFO_C("SS", fmt, ##__VA_ARGS__)
#define LOGE_SS(fmt, ...)     LOG_ERR_C("SS", fmt, ##__VA_ARGS__)

// Color-aware client logging (auto-disables when not a TTY or NO_COLOR is set)
static inline int _term_supports_color_file(FILE* f) {
    if (getenv("NO_COLOR") != NULL) return 0;
    if (!f) return 0;
    int fd = fileno(f);
    if (fd < 0) return 0;
    if (!isatty(fd)) return 0;
    const char* term = getenv("TERM");
    if (!term || strcmp(term, "dumb") == 0 || strcmp(term, "unknown") == 0) return 0;
    return 1;
}

#define ANSI_RED     "\033[31m"
#define ANSI_GREEN   "\033[32m"
#define ANSI_YELLOW  "\033[33m"
#define ANSI_BLUE    "\033[34m"
#define ANSI_MAGENTA "\033[35m"
#define ANSI_CYAN    "\033[36m"
#define ANSI_BOLD    "\033[1m"
#define ANSI_RESET   "\033[0m"

#undef LOG_CLIENT
#undef LOGE_CLIENT
#define LOG_CLIENT(fmt, ...)  do { \
    char _ts[24]; _get_ts(_ts, sizeof(_ts)); \
    if (_term_supports_color_file(stdout)) { \
        fprintf(stdout, "[%s] " ANSI_CYAN "[Client]" ANSI_RESET " " fmt, _ts, ##__VA_ARGS__); \
    } else { \
        fprintf(stdout, "[%s] [Client] " fmt, _ts, ##__VA_ARGS__); \
    } \
} while(0)

#define LOGE_CLIENT(fmt, ...) do { \
    char _ts[24]; _get_ts(_ts, sizeof(_ts)); \
    if (_term_supports_color_file(stderr)) { \
        fprintf(stderr, "[%s] " ANSI_RED "[Client]" ANSI_RESET " " fmt, _ts, ##__VA_ARGS__); \
    } else { \
        fprintf(stderr, "[%s] [Client] " fmt, _ts, ##__VA_ARGS__); \
    } \
} while(0)

#endif // LOGGING_H
