#ifndef SS_FILE_OPS_H
#define SS_FILE_OPS_H

#include "../protocol.h"
#include <stddef.h>

// File lifecycle operations
int ss_create_file_do(const MsgCreateFile* m, char* errbuf, size_t errlen);
int ss_delete_file_do(const char* filename);

#endif // SS_FILE_OPS_H
