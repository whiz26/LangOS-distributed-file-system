#include "ss_acl.h"
#include "ss_helpers.h"
#include "../common/common.h"
#include "../protocol.h"
#include <stdio.h>
#include <string.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

int ss_check_read_access(const char* filename, const char* requester) {
    if (!requester || requester[0] == '\0') return 0;
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) return 0;

    char owner[MAX_USERNAME_LEN] = {0};
    char readers[1024] = {0}, writers[1024] = {0};
    char line[2048];
    while (fgets(line, sizeof(line), mf)) {
        if (strncmp(line, "owner:", 6) == 0) { sscanf(line+6, "%63s", owner); }
        else if (strncmp(line, "readers:", 8) == 0) { strncpy(readers, line+8, sizeof(readers)-1); }
        else if (strncmp(line, "writers:", 8) == 0) { strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(readers); trim_both(writers);
    
    if (owner[0] && strncmp(owner, requester, MAX_USERNAME_LEN) == 0) return 1;
    if (list_contains(readers, requester)) return 1;
    if (list_contains(writers, requester)) return 1; // Writers can read
    return 0;
}

int ss_check_write_access(const char* filename, const char* requester) {
    if (!requester || requester[0] == '\0') return 0;
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) return 0;

    char owner[MAX_USERNAME_LEN] = {0};
    char writers[1024] = {0};
    char line[2048];
    while (fgets(line, sizeof(line), mf)) {
        if (strncmp(line, "owner:", 6) == 0) { sscanf(line+6, "%63s", owner); }
        else if (strncmp(line, "writers:", 8) == 0) { strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(writers);
    
    if (owner[0] && strncmp(owner, requester, MAX_USERNAME_LEN) == 0) return 1;
    if (list_contains(writers, requester)) return 1;
    return 0;
}

int ss_change_access(const char* filename, const char* requester, const char* target, int is_writer, int is_add, char* errbuf, size_t errlen) {
    if (!is_valid_filename(filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }

    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char owner[MAX_USERNAME_LEN] = {0};
    long long created = 0, updated = 0, accessed_keep = 0;
    char readers[1024] = {0}, writers[1024] = {0};
    char line[2048];
    while (fgets(line, sizeof(line), mf)) {
        if (strncmp(line, "owner:", 6) == 0) { sscanf(line+6, "%63s", owner); }
        else if (strncmp(line, "created:", 8) == 0) { sscanf(line+8, "%lld", &created); }
        else if (strncmp(line, "updated:", 8) == 0) { sscanf(line+8, "%lld", &updated); }
        else if (strncmp(line, "accessed:", 9) == 0) { long long t=0; if (sscanf(line+9, "%lld", &t)==1) { if (t>accessed_keep) accessed_keep=t; } }
        else if (strncmp(line, "readers:", 8) == 0) { strncpy(readers, line+8, sizeof(readers)-1); }
        else if (strncmp(line, "writers:", 8) == 0) { strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(readers); trim_both(writers);

    if (owner[0] == 0 || strncmp(owner, requester, MAX_USERNAME_LEN) != 0) {
        snprintf(errbuf, errlen, "Only owner may change access");
        return 403;
    }

    if (is_add) {
        if (is_writer) {
            if (list_contains(writers, target)) { snprintf(errbuf, errlen, "User already has writer access"); return 409; }
            list_append(writers, sizeof(writers), target);
            if (!list_contains(readers, target)) {
                list_append(readers, sizeof(readers), target);
            }
        } else {
            if (list_contains(readers, target)) { snprintf(errbuf, errlen, "User already has reader access"); return 409; }
            list_append(readers, sizeof(readers), target);
        }
    } else { // REMOVE
        int removed_w = list_remove(writers, target);
        int removed_r = list_remove(readers, target);
        if (removed_w == 0 && removed_r == 0) {
            snprintf(errbuf, errlen, "User not found");
            return 404;
        }
    }

    time_t now = time(NULL); updated = (long long)now;
    mf = fopen(meta, "w");
    if (!mf) { snprintf(errbuf, errlen, "Failed to write meta"); return 500; }
    fprintf(mf, "owner:%s\n", owner);
    fprintf(mf, "created:%lld\n", created);
    fprintf(mf, "updated:%lld\n", updated);
    if (accessed_keep > 0) { fprintf(mf, "accessed:%lld\n", accessed_keep); }
    fprintf(mf, "readers:%s%s\n", (readers[0]?" ":""), readers);
    fprintf(mf, "writers:%s%s\n", (writers[0]?" ":""), writers);
    fclose(mf);

    return 0;
}
