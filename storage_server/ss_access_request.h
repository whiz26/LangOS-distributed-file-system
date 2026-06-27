#ifndef SS_ACCESS_REQUEST_H
#define SS_ACCESS_REQUEST_H

#include "../protocol.h"
#include <stddef.h>

// Handle access request creation. Returns 0 on success, or HTTP-like error code.
int ss_access_request_create_do(const MsgAccessRequestCreate* msg, char* errbuf, size_t errlen);

// Handle listing access requests. Populates resp. Returns 0 on success, or error code.
int ss_access_request_list_do(const MsgAccessRequestList* msg, MsgAccessRequestListResp* resp, char* errbuf, size_t errlen);

// Handle responding to an access request (approve/deny). Returns 0 on success, or error code.
int ss_access_request_respond_do(const MsgAccessRequestRespond* msg, char* errbuf, size_t errlen);

#endif // SS_ACCESS_REQUEST_H
