#include "nm_connection.h"
#include "nm_registry.h"
#include "../common/common.h"
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <time.h>
#include <unistd.h>

static ConnectionInfo connections[MAX_CONNECTIONS];
static pthread_mutex_t connections_mutex = PTHREAD_MUTEX_INITIALIZER;

void nm_connections_init(void) {
    memset(connections, 0, sizeof(connections));
    for (int i = 0; i < MAX_CONNECTIONS; i++) {
        pthread_mutex_init(&connections[i].ss_io_mutex, NULL);
    }
}

int nm_connection_find_free_slot(void) {
    int slot = -1;
    pthread_mutex_lock(&connections_mutex);
    for (int i = 0; i < MAX_CONNECTIONS; i++) {
        if (connections[i].type == CONN_TYPE_FREE) {
            slot = i;
            break;
        }
    }
    pthread_mutex_unlock(&connections_mutex);
    return slot;
}

ConnectionInfo* nm_connection_get(int slot) {
    if (slot < 0 || slot >= MAX_CONNECTIONS) return NULL;
    return &connections[slot];
}

void nm_connections_lock(void) {
    pthread_mutex_lock(&connections_mutex);
}

void nm_connections_unlock(void) {
    pthread_mutex_unlock(&connections_mutex);
}

int nm_connection_choose_ss(void) {
    int ss_slots[MAX_CONNECTIONS];
    int count = 0;
    pthread_mutex_lock(&connections_mutex);
    for (int i = 0; i < MAX_CONNECTIONS; i++) {
        if (connections[i].type == CONN_TYPE_SS) {
            ss_slots[count++] = i;
        }
    }
    pthread_mutex_unlock(&connections_mutex);
    if (count == 0) return -1;
    
    // Pseudo-random selection
    static unsigned int seed = 0;
    if (seed == 0) seed = (unsigned int)time(NULL);
    int r = rand_r(&seed) % count;
    return ss_slots[r];
}

void nm_connection_remove_ss(int slot) {
    if (slot < 0 || slot >= MAX_CONNECTIONS) return;
    
    // First, remove all files hosted by this SS from the registry
    int count = nm_registry_get_count();
    FileRecord* records = (FileRecord*)malloc(count * sizeof(FileRecord));
    if (records) {
        int n = nm_registry_get_all_records(records, count);
        for (int i = 0; i < n; i++) {
            if (records[i].ss_slot == slot) {
                nm_registry_remove_file(records[i].filename);
            }
        }
        free(records);
    }

    // Clear the connection slot
    nm_connection_clear(slot);
}

void nm_connection_clear(int slot) {
    if (slot < 0 || slot >= MAX_CONNECTIONS) return;
    pthread_mutex_lock(&connections_mutex);
    connections[slot].type = CONN_TYPE_FREE;
    connections[slot].ip_addr[0] = '\0';
    connections[slot].socket = -1;
    connections[slot].client_port = 0;
    connections[slot].username[0] = '\0';
    // Re-initialize the mutex just in case (though not strictly necessary)
    pthread_mutex_destroy(&connections[slot].ss_io_mutex);
    pthread_mutex_init(&connections[slot].ss_io_mutex, NULL);
    pthread_mutex_unlock(&connections_mutex);
}
