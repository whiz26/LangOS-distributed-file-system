#ifndef SS_UNDO_H
#define SS_UNDO_H

#include <stddef.h>

int undo_snapshot(const char* filename, const char* filepath);
int undo_restore_last(const char* filename, char* errbuf, size_t errlen);

#endif // SS_UNDO_H
