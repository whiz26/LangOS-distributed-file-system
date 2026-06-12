#ifndef NM_CMD_HANDLER_H
#define NM_CMD_HANDLER_H

#include "../protocol.h"

// Passed to each connection thread
typedef struct {
    int socket;
    char ip_addr[64];
} ThreadArgs;

void handle_register_ss(int slot, const MsgRegisterSS* msg);
void handle_register_client(int slot, const MsgRegisterClient* msg);

// Entry point for the per-connection thread
void* handle_connection(void* arg);

#endif // NM_CMD_HANDLER_H
