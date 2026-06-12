#ifndef NM_CMD_CLIENT_H
#define NM_CMD_CLIENT_H

#include "../protocol.h"

// Handles commands coming from a connected client.
// Returns 0 if connection should continue, -1 if it should close.
int nm_handle_client_command(int slot, MsgHeader* header);

#endif // NM_CMD_CLIENT_H
