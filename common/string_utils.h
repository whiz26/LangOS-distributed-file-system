#ifndef STRING_UTILS_H
#define STRING_UTILS_H

#include <string.h>
#include <stdlib.h>
#include <ctype.h>

// --- Helpers for parsing and updating access lists ---

static inline int list_contains(const char* list, const char* user) {
    if (!user || !*user) return 0;
    char tmp[1024];
    strncpy(tmp, list ? list : "", sizeof(tmp)-1);
    tmp[sizeof(tmp)-1] = 0;
    for (char* p = tmp; *p; ++p) { if (*p==','||*p=='\n'||*p=='\r'||*p=='\t') *p=' '; }
    char* ctx = NULL; char* tok = strtok_r(tmp, " ", &ctx);
    while (tok) { if (strcmp(tok, user) == 0) return 1; tok = strtok_r(NULL, " ", &ctx); }
    return 0;
}

static inline void list_append(char* list, size_t cap, const char* user) {
    if (!user || !*user) return;
    size_t len = strlen(list);
    if (len == 0) {
        strncat(list, user, cap - strlen(list) - 1);
    } else {
        strncat(list, ",", cap - strlen(list) - 1);
        strncat(list, user, cap - strlen(list) - 1);
    }
}

static inline int list_remove(char* list, const char* user) {
    char tmp[1024]; strncpy(tmp, list ? list : "", sizeof(tmp)-1); tmp[sizeof(tmp)-1] = 0;
    char out[1024] = "";
    char* ctx = NULL; char* tok = strtok_r(tmp, ", \t\r\n", &ctx);
    int first = 1;
    int removed = 0;
    while (tok) {
        if (strcmp(tok, user) != 0) {
            if (!first) strncat(out, ",", sizeof(out)-1);
            strncat(out, tok, sizeof(out)-1);
            first = 0;
        } else {
            removed++;
        }
        tok = strtok_r(NULL, ", \t\r\n", &ctx);
    }
    strncpy(list, out, 1023);
    list[1023] = 0;
    return removed;
}

static inline void trim_both(char* s) {
    if (!s) return;
    // left trim
    char* p = s;
    while (*p && isspace((unsigned char)*p)) p++;
    if (p != s) {
        size_t len = strlen(p);
        memmove(s, p, len + 1);
    }
    // right trim
    size_t n = strlen(s);
    while (n > 0 && isspace((unsigned char)s[n-1])) { s[n-1] = 0; n--; }
}

// Helper function to remove trailing newline from fgets
static inline void remove_newline(char* str) {
    str[strcspn(str, "\n")] = 0;
}

// Portable strdup to avoid missing prototype issues on some platforms
static inline char* safe_strdup(const char* s) {
    if (!s) return NULL;
    size_t n = strlen(s) + 1;
    char* p = (char*)malloc(n);
    if (!p) return NULL;
    memcpy(p, s, n);
    return p;
}

#endif // STRING_UTILS_H
