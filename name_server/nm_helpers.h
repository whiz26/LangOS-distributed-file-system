#ifndef NM_HELPERS_H
#define NM_HELPERS_H

#include "../protocol.h"

void nm_send_error(int socket, int code, const char* msg);
void nm_send_ack(int socket);

// Fetch file contents from SS using client port (header-based READ)
// Allocates *out_data, caller must free. Returns 0 on success, < 0 on error.
int nm_fetch_file_from_ss(const char* ss_ip, int ss_port, const char* filename, const char* requester, char** out_data, int* out_size);

#endif // NM_HELPERS_H
