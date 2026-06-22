#include "ss_locks.h"
#include "../protocol.h"
#include <pthread.h>
#include <string.h>

#define MAX_SENTENCE_LOCKS 2048

typedef struct {
    int in_use;
    char filename[MAX_FILENAME_LEN];
    int sentence_index; // 0-based
    int owner_fd;       // socket fd of owner holding the lock
} SentenceLock;

static SentenceLock g_sentence_locks[MAX_SENTENCE_LOCKS];
static pthread_mutex_t g_sentence_locks_mutex = PTHREAD_MUTEX_INITIALIZER;

void init_sentence_locks(void) {
    // Statically initialized, but provided for completeness
}

int sentence_lock_find(const char* filename, int idx) {
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use &&
            g_sentence_locks[i].sentence_index == idx &&
            strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0) {
            return i;
        }
    }
    return -1;
}

int sentence_lock_acquire_nowait_owner(const char* filename, int idx, int owner_fd) {
    int rc = -1;
    pthread_mutex_lock(&g_sentence_locks_mutex);
    // already locked?
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use &&
            g_sentence_locks[i].sentence_index == idx &&
            strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0) {
            pthread_mutex_unlock(&g_sentence_locks_mutex);
            return -1;
        }
    }
    // find free slot
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (!g_sentence_locks[i].in_use) {
            g_sentence_locks[i].in_use = 1;
            strncpy(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN-1);
            g_sentence_locks[i].filename[MAX_FILENAME_LEN-1] = 0;
            g_sentence_locks[i].sentence_index = idx;
            g_sentence_locks[i].owner_fd = owner_fd;
            rc = 0;
            break;
        }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
    return rc;
}

int sentence_lock_owned_by(const char* filename, int idx, int owner_fd) {
    int owned = 0;
    pthread_mutex_lock(&g_sentence_locks_mutex);
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use &&
            g_sentence_locks[i].sentence_index == idx &&
            g_sentence_locks[i].owner_fd == owner_fd &&
            strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0) {
            owned = 1; break;
        }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
    return owned;
}

void sentence_lock_release(const char* filename, int idx) {
    pthread_mutex_lock(&g_sentence_locks_mutex);
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use &&
            g_sentence_locks[i].sentence_index == idx &&
            strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0) {
            g_sentence_locks[i].in_use = 0;
            g_sentence_locks[i].filename[0] = '\0';
            g_sentence_locks[i].sentence_index = 0;
            g_sentence_locks[i].owner_fd = -1;
            break;
        }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
}

void sentence_lock_release_all_for_owner(int owner_fd) {
    pthread_mutex_lock(&g_sentence_locks_mutex);
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use && g_sentence_locks[i].owner_fd == owner_fd) {
            g_sentence_locks[i].in_use = 0;
            g_sentence_locks[i].filename[0] = '\0';
            g_sentence_locks[i].sentence_index = 0;
            g_sentence_locks[i].owner_fd = -1;
        }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
}

int sentence_lock_find_for_owner(const char* filename, int owner_fd) {
    int res = -1;
    pthread_mutex_lock(&g_sentence_locks_mutex);
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use &&
            g_sentence_locks[i].owner_fd == owner_fd &&
            strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0) {
            res = g_sentence_locks[i].sentence_index;
            break;
        }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
    return res;
}

void sentence_lock_shift_from(const char* filename, int from_index, int delta) {
    pthread_mutex_lock(&g_sentence_locks_mutex);
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use && strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0 && g_sentence_locks[i].sentence_index >= from_index) {
            g_sentence_locks[i].sentence_index += delta;
        }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
}

int sentence_lock_any_from(const char* filename, int from_index) {
    int found = 0;
    pthread_mutex_lock(&g_sentence_locks_mutex);
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use &&
            strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0 &&
            g_sentence_locks[i].sentence_index >= from_index) {
            found = 1; break;
        }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
    return found;
}

int sentence_lock_any_for_file(const char* filename) {
    int found = 0;
    pthread_mutex_lock(&g_sentence_locks_mutex);
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (g_sentence_locks[i].in_use && strncmp(g_sentence_locks[i].filename, filename, MAX_FILENAME_LEN) == 0) { found = 1; break; }
    }
    pthread_mutex_unlock(&g_sentence_locks_mutex);
    return found;
}

