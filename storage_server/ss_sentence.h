#ifndef SS_SENTENCE_H
#define SS_SENTENCE_H

#include <stddef.h>

void write_with_delimiter_spaces(void* tf_ptr, const char* buf, size_t len);
int ss_write_replace_sentence(const char* filename, int sidx, const char* repl, char* errbuf, size_t errlen);
int ss_write_insert_sentence(const char* filename, int insert_idx, const char* repl, char* errbuf, size_t errlen);

#endif // SS_SENTENCE_H
