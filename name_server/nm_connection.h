#ifndef NM_CONNECTION_H
#define NM_CONNECTION_H

#include "../protocol.h"
#include <netinet/in.h>
#include <pthread.h>

#define MAX_CONNECTIONS 1024 // Max clients + storage servers

typedef enum {
    CONN_TYPE_FREE = 0,
    CONN_TYPE_SS = 1,
    CONN_TYPE_CLIENT = 2
} ConnectionType;

typedef struct {
    int socket;
    ConnectionType type;
    char ip_addr[INET_ADDRSTRLEN];
    
    // Client-specific data
    char username[MAX_USERNAME_LEN];

    // SS-specific data
    int client_port; // Port clients should use to connect to this SS
    pthread_mutex_t ss_io_mutex; // Serialize NM<->SS request/response
} ConnectionInfo;

void nm_connections_init(void);

// Find a free slot in the connections array, returns slot index or -1 if full
int nm_connection_find_free_slot(void);

// Get a pointer to the connection info for a slot
ConnectionInfo* nm_connection_get(int slot);

// Lock the global connections mutex (if needed for iterating)
void nm_connections_lock(void);
void nm_connections_unlock(void);

// Returns a random active SS slot, or -1 if none
int nm_connection_choose_ss(void);

// Removes an SS connection, clearing it out. 
// Note: also requires removing files hosted by this SS from the registry.
void nm_connection_remove_ss(int slot);

// Clear a connection slot completely
void nm_connection_clear(int slot);

#endif // NM_CONNECTION_H
