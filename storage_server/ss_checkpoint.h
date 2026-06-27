#ifndef SS_CHECKPOINT_H
#define SS_CHECKPOINT_H

#include "../protocol.h"
#include <stddef.h>

// Handle checkpoint create request. Returns 0 on success, or HTTP-like error code.
int ss_checkpoint_create_do(const MsgCheckpointCreate* msg, char* errbuf, size_t errlen);

// Handle checkpoint list request. Populates resp. Returns 0 on success, or error code.
int ss_checkpoint_list_do(const MsgCheckpointList* msg, MsgCheckpointListResponse* resp, char* errbuf, size_t errlen);

// Handle checkpoint view. Populates size_out and path_out. Returns 0 on success.
int ss_checkpoint_view_do(const MsgCheckpointView* msg, long long* size_out, char* path_out, size_t path_sz, char* errbuf, size_t errlen);

// Handle checkpoint revert. Returns 0 on success.
int ss_checkpoint_revert_do(const MsgCheckpointRevert* msg, char* errbuf, size_t errlen);

#endif // SS_CHECKPOINT_H
