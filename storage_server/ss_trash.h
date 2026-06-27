#ifndef SS_TRASH_H
#define SS_TRASH_H

#include "../protocol.h"
#include <stddef.h>

// Handle trash list request. Populates resp. Returns 0 on success, or HTTP-like error code.
int ss_trash_list_do(const MsgTrashList* msg, MsgTrashListResp* resp, char* errbuf, size_t errlen);

// Handle trash recover request. Returns 0 on success, or error code.
int ss_trash_recover_do(const MsgTrashRecover* msg, char* errbuf, size_t errlen);

// Handle trash empty request. Returns 0 on success, or error code.
int ss_trash_empty_do(const MsgTrashEmpty* msg, char* errbuf, size_t errlen);

#endif // SS_TRASH_H
