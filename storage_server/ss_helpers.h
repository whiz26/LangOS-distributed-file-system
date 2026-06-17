#ifndef SS_HELPERS_H
#define SS_HELPERS_H

#include <stddef.h>

// Basic filesystem and string helpers for Storage Server
int ensure_dir(const char* path);
int is_valid_filename(const char* fn);
int file_exists(const char* path);

// For parsing sentences
int parse_is_delim(char c);
int count_sentences_in_text(const char* s);

#endif // SS_HELPERS_H
