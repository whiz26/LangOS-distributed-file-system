#ifndef SS_CLIENT_HANDLER_H
#define SS_CLIENT_HANDLER_H

#include <stdint.h>

typedef struct {
    int client_socket;
    char client_ip[64];
    int client_port;
} ClientSessionArgs;

// Thread entry point for handling one client connection
void* handle_one_client(void* arg);

// Thread entry point for accepting client connections
// arg is expected to be a pointer to int (the port to listen on)
void* handle_client_connections(void* arg);

#endif // SS_CLIENT_HANDLER_H
