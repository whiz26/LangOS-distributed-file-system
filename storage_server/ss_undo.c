#include "ss_undo.h"
#include "ss_helpers.h"
#include "../common/common.h"
#include "../protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <dirent.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

static int ensure_undo_root(void) {
    char root[512]; snprintf(root, sizeof(root), STORAGE_ROOT "/.undo");
    if (ensure_dir(STORAGE_ROOT) != 0) return -1;
    return ensure_dir(root);
}

static int ensure_undo_dir_for(const char* filename, char* out_dir, size_t out_sz) {
    if (!is_valid_filename(filename)) return -1;
    if (ensure_undo_root() != 0) return -1;
    snprintf(out_dir, out_sz, STORAGE_ROOT "/.undo/%s", filename);
    if (ensure_dir(out_dir) != 0) return -1;
    return 0;
}

static long find_next_undo_index(const char* dirpath) {
    long max_idx = 0;
    DIR* d = opendir(dirpath);
    if (!d) return 1;
    struct dirent* ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
        char* endptr = NULL; long v = strtol(ent->d_name, &endptr, 10);
        if (endptr && (*endptr == '\0' || strcmp(endptr, ".bak") == 0)) {
            if (v > max_idx) max_idx = v;
        }
    }
    closedir(d);
    return max_idx + 1;
}

int undo_snapshot(const char* filename, const char* filepath) {
    char dir[512]; if (ensure_undo_dir_for(filename, dir, sizeof(dir)) != 0) return -1;
    long idx = find_next_undo_index(dir);
    char bakpath[700]; snprintf(bakpath, sizeof(bakpath), "%s/%ld.bak", dir, idx);
    FILE* src = fopen(filepath, "rb"); if (!src) return -1;
    FILE* dst = fopen(bakpath, "wb"); if (!dst) { fclose(src); return -1; }
    char buf[4096]; size_t n;
    while ((n = fread(buf, 1, sizeof(buf), src)) > 0) {
        if (fwrite(buf, 1, n, dst) != n) { fclose(src); fclose(dst); return -1; }
    }
    fclose(src); fclose(dst);
    return 0;
}

int undo_restore_last(const char* filename, char* errbuf, size_t errlen) {
    if (!is_valid_filename(filename)) { snprintf(errbuf, errlen, "Invalid filename"); return -1; }
    char dir[512]; if (ensure_undo_dir_for(filename, dir, sizeof(dir)) != 0) { snprintf(errbuf, errlen, "No undo history"); return -1; }
    long best = -1; char bestname[512] = {0};
    DIR* d = opendir(dir); if (!d) { snprintf(errbuf, errlen, "No undo history"); return -1; }
    struct dirent* ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
        char* endptr = NULL; long v = strtol(ent->d_name, &endptr, 10);
        if (endptr && (*endptr == '\0' || strcmp(endptr, ".bak") == 0)) {
            if (v > best) { best = v; strncpy(bestname, ent->d_name, sizeof(bestname)-1); }
        }
    }
    closedir(d);
    if (best < 0) { snprintf(errbuf, errlen, "No undo history"); return -1; }
    char bakpath[700]; snprintf(bakpath, sizeof(bakpath), "%s/%s", dir, bestname);
    char content[600]; snprintf(content, sizeof(content), STORAGE_ROOT "/%s", filename);
    char tmp[700]; snprintf(tmp, sizeof(tmp), "%s.tmp", content);
    FILE* src = fopen(bakpath, "rb"); if (!src) { snprintf(errbuf, errlen, "Open backup failed"); return -1; }
    FILE* dst = fopen(tmp, "wb"); if (!dst) { fclose(src); snprintf(errbuf, errlen, "Tmp open failed"); return -1; }
    char buf[4096]; size_t n;
    while ((n = fread(buf, 1, sizeof(buf), src)) > 0) {
        if (fwrite(buf, 1, n, dst) != n) { fclose(src); fclose(dst); remove(tmp); snprintf(errbuf, errlen, "Write failed"); return -1; }
    }
    fclose(src); fclose(dst);
    if (rename(tmp, content) != 0) { remove(tmp); snprintf(errbuf, errlen, "Replace failed"); return -1; }
    remove(bakpath);
    // Update metadata 'updated' while preserving 'accessed' and ACL lines
    char meta[600]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", filename);
    // Read existing meta to preserve fields
    char owner[MAX_USERNAME_LEN]={0}; long long created=0; long long accessed_keep=0; char readers[1024]={0}; char writers[1024]={0};
    FILE* mfr = fopen(meta, "r");
    if (mfr) {
        char linebuf[2048];
        while (fgets(linebuf, sizeof(linebuf), mfr)) {
            if (strncmp(linebuf, "owner:",6)==0) { sscanf(linebuf+6, "%63s", owner); }
            else if (strncmp(linebuf, "created:",8)==0) { sscanf(linebuf+8, "%lld", &created); }
            else if (strncmp(linebuf, "accessed:",9)==0) { long long t=0; if (sscanf(linebuf+9, "%lld", &t)==1 && t>accessed_keep) accessed_keep=t; }
            else if (strncmp(linebuf, "readers:",8)==0) { strncpy(readers, linebuf+8, sizeof(readers)-1); }
            else if (strncmp(linebuf, "writers:",8)==0) { strncpy(writers, linebuf+8, sizeof(writers)-1); }
        }
        fclose(mfr);
        trim_both(readers); trim_both(writers);
    }
    FILE* mfw = fopen(meta, "w");
    if (mfw) {
        time_t now = time(NULL);
        fprintf(mfw, "owner:%s\n", owner);
        fprintf(mfw, "created:%lld\n", created);
        fprintf(mfw, "updated:%lld\n", (long long)now);
        if (accessed_keep>0) fprintf(mfw, "accessed:%lld\n", accessed_keep);
        fprintf(mfw, "readers:%s%s\n", (readers[0]?" ":""), readers);
        fprintf(mfw, "writers:%s%s\n", (writers[0]?" ":""), writers);
        fclose(mfw);
    }
    return 0;
}
