#include "ss_file_ops.h"
#include "ss_helpers.h"
#include "../protocol.h"
#include <stdio.h>
#include <string.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

int ss_create_file_do(const MsgCreateFile* m, char* errbuf, size_t errlen) {
    if (ensure_dir(STORAGE_ROOT) != 0) {
        snprintf(errbuf, errlen, "Failed to create storage dir");
        return -1;
    }
    if (!is_valid_filename(m->filename)) {
        snprintf(errbuf, errlen, "Invalid filename");
        return -1;
    }
    char txt[512], meta[512];

    // Store content exactly as provided (no extra .txt)
    snprintf(txt, sizeof(txt),  STORAGE_ROOT "/%s",       m->filename);
    snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", m->filename);

    if (file_exists(txt) || file_exists(meta)) {
        snprintf(errbuf, errlen, "File already exists");
        return -1;
    }

    FILE* f = fopen(txt, "w");
    if (!f) {
        snprintf(errbuf, errlen, "Cannot create content file");
        return -1;
    }
    fclose(f);

    FILE* mf = fopen(meta, "w");
    if (!mf) {
        snprintf(errbuf, errlen, "Cannot create metadata file");
        return -1;
    }
    time_t now = time(NULL);
    fprintf(mf, "owner:%s\n", m->owner);
    fprintf(mf, "created:%lld\n", (long long)now);
    fprintf(mf, "updated:%lld\n", (long long)now);
    // Write empty lists with no trailing space after colon for stable formatting
    fprintf(mf, "readers:\n");
    fprintf(mf, "writers:\n");
    fclose(mf);

    return 0;
}

int ss_delete_file_do(const char* filename) {
    if (!is_valid_filename(filename)) {
        return -1;
    }
    if (ensure_dir(STORAGE_ROOT) != 0) {
        return -1;
    }
    char txt[512], meta[512];
    snprintf(txt, sizeof(txt),  STORAGE_ROOT "/%s",       filename);
    snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", filename);

    // Determine owner from meta to place into trash subdir
    FILE* mf = fopen(meta, "r");
    if (!mf) return -1;
    char owner[MAX_USERNAME_LEN] = {0}; char line[1024];
    while (fgets(line, sizeof(line), mf)) {
        if (strncmp(line, "owner:", 6) == 0) { sscanf(line+6, "%63s", owner); break; }
    }
    fclose(mf);
    if (!owner[0]) return -1;

    // Prepare trash directories: ss_data/.trash/<owner>
    char trash_root[512]; snprintf(trash_root, sizeof(trash_root), STORAGE_ROOT "/.trash");
    if (ensure_dir(trash_root) != 0) return -1;
    char trash_owner[512]; snprintf(trash_owner, sizeof(trash_owner), STORAGE_ROOT "/.trash/%s", owner);
    if (ensure_dir(trash_owner) != 0) return -1;

    // Build destination paths
    char dst_txt[1024], dst_meta[1024];
    snprintf(dst_txt, sizeof(dst_txt),   "%s/%s", trash_owner, filename);
    snprintf(dst_meta, sizeof(dst_meta), "%s/%s.meta", trash_owner, filename);

    // If destination files already exist in trash, remove them first
    remove(dst_txt); remove(dst_meta);

    // Move content and meta into trash (atomic rename on same filesystem)
    if (rename(txt, dst_txt) != 0) return -1;
    if (rename(meta, dst_meta) != 0) {
        // Attempt to rollback content move if meta move fails
        rename(dst_txt, txt);
        return -1;
    }
    return 0;
}
