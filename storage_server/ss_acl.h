#ifndef SS_ACL_H
#define SS_ACL_H

#include <stddef.h>

// Change access for a target user.
// is_writer: 1 for writer, 0 for reader.
// is_add: 1 to add, 0 to remove.
// Returns 0 on success, or an ErrorCode equivalent (e.g. 403, 404, 409) on failure, filling errbuf.
int ss_change_access(const char* filename, const char* requester, const char* target, int is_writer, int is_add, char* errbuf, size_t errlen);

// Check if a user has read access. Returns 1 if authorized, 0 otherwise.
int ss_check_read_access(const char* filename, const char* requester);

// Check if a user has write access. Returns 1 if authorized, 0 otherwise.
int ss_check_write_access(const char* filename, const char* requester);

#endif // SS_ACL_H
