#include "ss_helpers.h"
#include "../protocol.h"
#include <sys/types.h>
#include <sys/stat.h>
#include <string.h>
#include <ctype.h>
#include <unistd.h>

#if defined(_WIN32)
#include <direct.h>
#define mkdir(dir, mode) _mkdir(dir)
#endif

int ensure_dir(const char* path) {
    struct stat st;
    if (stat(path, &st) == 0) {
        return S_ISDIR(st.st_mode) ? 0 : -1;
    }
    if (mkdir(path, 0777) == 0) return 0;
    return -1;
}

int is_valid_filename(const char* fn) {
    if (!fn || !*fn) return 0;
    size_t len = strlen(fn);
    if (len >= MAX_FILENAME_LEN) return 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)fn[i];
        if (c == '/' || c == '\\') return 0;
        if (!(isalnum(c) || c=='_' || c=='-' || c=='.')) return 0;
    }
    return 1;
}

int file_exists(const char* path) {
    struct stat st;
    return stat(path, &st) == 0;
}

int parse_is_delim(char c) {
    return (c == '.' || c == '!' || c == '?');
}

int count_sentences_in_text(const char* s) {
    if (!s) return 0;
    int cnt = 0;
    for (const char* p = s; *p; ++p) {
        if (parse_is_delim(*p)) cnt++;
    }
    return cnt;
}
