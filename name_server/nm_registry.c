#include "nm_registry.h"
#include "../common/common.h"
#include "../protocol.h"
#include <string.h>
#include <pthread.h>
#include <stdlib.h>
#include <stdio.h>
#include <ctype.h>

#define MAX_FILES 10000
static FileRecord file_registry[MAX_FILES];
static int file_count = 0;
static pthread_mutex_t file_registry_mutex = PTHREAD_MUTEX_INITIALIZER;

#define FILE_INDEX_BUCKETS 4096
typedef struct FileIndexNode {
    char key[MAX_FILENAME_LEN];
    int idx;
    struct FileIndexNode* next;
} FileIndexNode;

static FileIndexNode* file_index[FILE_INDEX_BUCKETS];
static pthread_mutex_t file_index_mutex = PTHREAD_MUTEX_INITIALIZER;

static unsigned long fnv1a_hash(const char* s) {
    unsigned long h = 1469598103934665603ULL;
    while (*s) {
        h ^= (unsigned char)(*s++);
        h *= 1099511628211ULL;
    }
    return (unsigned long)h;
}

static inline int bucket_for(const char* key) {
    return (int)(fnv1a_hash(key) & (FILE_INDEX_BUCKETS - 1));
}

static void file_index_clear_unlocked(void) {
    for (int i = 0; i < FILE_INDEX_BUCKETS; i++) {
        FileIndexNode* n = file_index[i];
        while (n) { FileIndexNode* nx = n->next; free(n); n = nx; }
        file_index[i] = NULL;
    }
}

static void file_index_build(void) {
    pthread_mutex_lock(&file_index_mutex);
    file_index_clear_unlocked();
    pthread_mutex_lock(&file_registry_mutex);
    for (int i = 0; i < file_count; i++) {
        const char* k = file_registry[i].filename;
        if (!k[0]) continue;
        int b = bucket_for(k);
        FileIndexNode* n = (FileIndexNode*)calloc(1, sizeof(FileIndexNode));
        if (!n) continue;
        strncpy(n->key, k, sizeof(n->key)-1);
        n->idx = i;
        n->next = file_index[b];
        file_index[b] = n;
    }
    pthread_mutex_unlock(&file_registry_mutex);
    pthread_mutex_unlock(&file_index_mutex);
}

static void file_index_insert(const char* filename, int idx) {
    if (!filename || !*filename || idx < 0) return;
    pthread_mutex_lock(&file_index_mutex);
    int b = bucket_for(filename);
    for (FileIndexNode* n = file_index[b]; n; n = n->next) {
        if (strncmp(n->key, filename, MAX_FILENAME_LEN) == 0) { 
            n->idx = idx; 
            pthread_mutex_unlock(&file_index_mutex); 
            return; 
        }
    }
    FileIndexNode* n = (FileIndexNode*)calloc(1, sizeof(FileIndexNode));
    if (n) {
        strncpy(n->key, filename, sizeof(n->key)-1);
        n->idx = idx;
        n->next = file_index[b];
        file_index[b] = n;
    }
    pthread_mutex_unlock(&file_index_mutex);
}

static int file_index_find(const char* filename) {
    if (!filename || !*filename) return -1;
    int b = bucket_for(filename);
    pthread_mutex_lock(&file_index_mutex);
    for (FileIndexNode* n = file_index[b]; n; n = n->next) {
        if (strncmp(n->key, filename, MAX_FILENAME_LEN) == 0) {
            int idx = n->idx;
            pthread_mutex_unlock(&file_index_mutex);
            return idx;
        }
    }
    pthread_mutex_unlock(&file_index_mutex);
    return -1;
}

void nm_registry_init(void) {
    file_count = 0;
    memset(file_registry, 0, sizeof(file_registry));
    pthread_mutex_lock(&file_index_mutex);
    file_index_clear_unlocked();
    pthread_mutex_unlock(&file_index_mutex);
}

void nm_registry_add_file_if_absent(const char* filename, const char* owner, int ss_slot) {
    if (!filename || !*filename) return;
    int existing = file_index_find(filename);
    if (existing >= 0) {
        pthread_mutex_lock(&file_registry_mutex);
        file_registry[existing].ss_slot = ss_slot;
        if (owner && *owner) {
            strncpy(file_registry[existing].owner, owner, MAX_USERNAME_LEN-1);
        }
        pthread_mutex_unlock(&file_registry_mutex);
        return;
    }

    pthread_mutex_lock(&file_registry_mutex);
    if (file_count < MAX_FILES) {
        int idx = file_count++;
        strncpy(file_registry[idx].filename, filename, MAX_FILENAME_LEN-1);
        if (owner && *owner) {
            strncpy(file_registry[idx].owner, owner, MAX_USERNAME_LEN-1);
        } else {
            file_registry[idx].owner[0] = '\0';
        }
        file_registry[idx].ss_slot = ss_slot;
        file_index_insert(filename, idx);
    }
    pthread_mutex_unlock(&file_registry_mutex);
}

void nm_registry_remove_file(const char* filename) {
    if (!filename || !*filename) return;
    int idx = file_index_find(filename);
    if (idx >= 0) {
        pthread_mutex_lock(&file_registry_mutex);
        file_registry[idx].filename[0] = '\0'; // Tombstone
        pthread_mutex_unlock(&file_registry_mutex);
        file_index_build(); // Rebuild index to remove it fully
    }
}

int nm_registry_get_file(const char* filename, FileRecord* out_record) {
    int idx = file_index_find(filename);
    if (idx >= 0) {
        pthread_mutex_lock(&file_registry_mutex);
        if (file_registry[idx].filename[0] != '\0') {
            if (out_record) {
                *out_record = file_registry[idx];
            }
            pthread_mutex_unlock(&file_registry_mutex);
            return 1;
        }
        pthread_mutex_unlock(&file_registry_mutex);
    }
    return 0;
}

int nm_registry_get_ss_for_file(const char* filename) {
    int idx = file_index_find(filename);
    if (idx >= 0) {
        pthread_mutex_lock(&file_registry_mutex);
        int ss_slot = -1;
        if (file_registry[idx].filename[0] != '\0') {
            ss_slot = file_registry[idx].ss_slot;
        }
        pthread_mutex_unlock(&file_registry_mutex);
        return ss_slot;
    }
    return -1;
}

static int nm_list_contains(const char* list, const char* user) {
    if (!list || !user || !*user) return 0;
    const unsigned char* p = (const unsigned char*)list;
    while (*p) {
        while (*p && (isspace(*p) || *p==',')) p++;
        if (!*p) break;
        char tok[MAX_USERNAME_LEN] = {0};
        size_t k = 0;
        while (*p && !(isspace(*p) || *p==',')) {
            if (k + 1 < sizeof(tok)) tok[k++] = (char)*p;
            p++;
        }
        tok[k] = '\0';
        if (tok[0] && strncmp(tok, user, MAX_USERNAME_LEN) == 0) return 1;
    }
    return 0;
}

int nm_registry_list_files_for_user(const char* username, int include_size, char* output, int max_len) {
    int offset = 0;
    pthread_mutex_lock(&file_registry_mutex);
    for (int i = 0; i < file_count; i++) {
        if (file_registry[i].filename[0] == '\0') continue;
        int has_access = 0;
        if (username[0] == '\0') {
            has_access = 1; // Admin/empty means all
        } else if (strncmp(file_registry[i].owner, username, MAX_USERNAME_LEN) == 0) {
            has_access = 1;
        } else if (nm_list_contains(file_registry[i].readers, username) || 
                   nm_list_contains(file_registry[i].writers, username)) {
            has_access = 1;
        }

        if (has_access) {
            int n;
            if (include_size) {
                n = snprintf(output + offset, max_len - offset, "%s (Size: %lld bytes)\n", file_registry[i].filename, file_registry[i].size_bytes);
            } else {
                n = snprintf(output + offset, max_len - offset, "%s\n", file_registry[i].filename);
            }
            if (n < 0 || n >= (max_len - offset)) break;
            offset += n;
        }
    }
    pthread_mutex_unlock(&file_registry_mutex);
    return offset;
}

void nm_registry_update_file_info(const char* filename, const MsgInfoResponse* info) {
    int idx = file_index_find(filename);
    if (idx >= 0) {
        pthread_mutex_lock(&file_registry_mutex);
        if (file_registry[idx].filename[0] != '\0') {
            strncpy(file_registry[idx].info_str, info->info, sizeof(file_registry[idx].info_str)-1);
            file_registry[idx].info_str[sizeof(file_registry[idx].info_str)-1] = '\0';
            
            // Extract some metadata manually from info_str
            const char* size_ptr = strstr(file_registry[idx].info_str, "size: ");
            if (size_ptr) {
                sscanf(size_ptr, "size: %lld", &file_registry[idx].size_bytes);
            }
            // we can extract others if we wanted to
        }
        pthread_mutex_unlock(&file_registry_mutex);
    }
}

int nm_registry_get_all_records(FileRecord* out_records, int max_records) {
    int count = 0;
    pthread_mutex_lock(&file_registry_mutex);
    for (int i = 0; i < file_count && count < max_records; i++) {
        if (file_registry[i].filename[0] != '\0') {
            out_records[count++] = file_registry[i];
        }
    }
    pthread_mutex_unlock(&file_registry_mutex);
    return count;
}

int nm_registry_get_count(void) {
    return file_count;
}
