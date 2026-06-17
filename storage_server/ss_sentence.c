#include "ss_sentence.h"
#include "ss_helpers.h"
#include "ss_undo.h"
#include "../protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

// Write replacement text ensuring a single space after sentence delimiters
// if the next character is not whitespace or end-of-text.
void write_with_delimiter_spaces(void* tf_ptr, const char* buf, size_t len) {
    FILE* tf = (FILE*)tf_ptr;
    for (size_t i = 0; i < len; ++i) {
        char c = buf[i];
        fputc(c, tf);
        if (parse_is_delim(c)) {
            char next = (i + 1 < len) ? buf[i + 1] : '\0';
            if (next && next != ' ' && next != '\n' && next != '\t' && next != '\r') {
                // inject exactly one space
                fputc(' ', tf);
            }
        }
    }
}

static int ss_write_replace_sentence_impl(const char* filepath, int sidx, const char* repl, char* errbuf, size_t errlen) {
    // Read entire file
    FILE* f = fopen(filepath, "rb");
    if (!f) { snprintf(errbuf, errlen, "Open failed"); return -1; }
    if (fseek(f, 0, SEEK_END) != 0) { fclose(f); snprintf(errbuf, errlen, "Seek failed"); return -1; }
    long sz = ftell(f);
    if (sz < 0) { fclose(f); snprintf(errbuf, errlen, "Tell failed"); return -1; }
    rewind(f);
    char* data = (char*)malloc((size_t)sz + 1);
    if (!data) { fclose(f); snprintf(errbuf, errlen, "OOM"); return -1; }
    size_t rd = fread(data, 1, (size_t)sz, f);
    fclose(f);
    data[rd] = '\0';

    // Create tmp path
    char tmppath[600];
    snprintf(tmppath, sizeof(tmppath), "%s.tmp", filepath);
    FILE* tf = fopen(tmppath, "wb");
    if (!tf) { free(data); snprintf(errbuf, errlen, "Tmp open failed"); return -1; }

    // Walk sentences
    size_t i = 0, n = rd; int idx = 0; int replaced = 0; int wrote_any = 0;
    while (i < n) {
        size_t start = i;
        // advance until delimiter or EOF
        while (i < n && !parse_is_delim(data[i])) i++;
        if (i < n && parse_is_delim(data[i])) {
            i++; // include delimiter
            // include trailing whitespace
            while (i < n && (data[i] == ' ' || data[i] == '\n' || data[i] == '\t' || data[i] == '\r')) i++;
        }
        size_t end = i; // [start,end)
        if (idx == sidx) {
            // Write replacement trimmed (avoid accumulating extra spaces)
            size_t rlen = strnlen(repl, 2048);
            size_t rstart = 0; while (rstart < rlen && isspace((unsigned char)repl[rstart])) rstart++;
            size_t rend = rlen; while (rend > rstart && isspace((unsigned char)repl[rend-1])) rend--;
            // Special case: a single '.' means explicit delete — remove the sentence entirely
            if (rend == rstart + 1 && repl[rstart] == '.') {
                // Do not write this sentence or its trailing whitespace
                replaced = 1;
            } else {
                if (rend > rstart) { write_with_delimiter_spaces(tf, repl + rstart, rend - rstart); wrote_any = 1; }
                // preserve original trailing whitespace so next sentence stays separated
                size_t ws_start = end;
                while (ws_start > start && (data[ws_start-1] == ' ' || data[ws_start-1] == '\n' || data[ws_start-1] == '\t' || data[ws_start-1] == '\r')) ws_start--;
                if (wrote_any && end > ws_start) fwrite(data + ws_start, 1, end - ws_start, tf);
                replaced = 1;
            }
        } else {
            if (end > start) {
                // Avoid leading whitespace at beginning of file after deletions
                size_t start2 = start;
                if (!wrote_any) {
                    while (start2 < end && (data[start2] == ' ' || data[start2] == '\n' || data[start2] == '\t' || data[start2] == '\r')) start2++;
                }
                if (end > start2) { fwrite(data + start2, 1, end - start2, tf); wrote_any = 1; }
            }
        }
        idx++;
    }

    // Handle empty file case or missing last sentence (no delim)
    if (idx == 0) {
        // empty file — index must be 0 to replace
        if (sidx == 0) {
            size_t rlen = strnlen(repl, 2048);
            if (rlen > 0) write_with_delimiter_spaces(tf, repl, rlen);
            replaced = 1;
            idx = 1;
        }
    }

    fclose(tf);

    // If target is exactly the next sentence (append), write it now
    if (!replaced && sidx == idx) {
        FILE* tf2 = fopen(tmppath, "ab");
        if (!tf2) {
            remove(tmppath);
            snprintf(errbuf, errlen, "Tmp reopen failed");
            free(data);
            return -1;
        }
        // Append replacement, avoiding extra spaces: add a separator only if
        // file doesn't end with whitespace AND replacement doesn't start with whitespace
        size_t rlen = strnlen(repl, 2048);
        size_t rstart = 0; while (rstart < rlen && isspace((unsigned char)repl[rstart])) rstart++;
        size_t rend = rlen; while (rend > rstart && isspace((unsigned char)repl[rend-1])) rend--;
        if (n > 0 && rstart < rend) {
            char last = data[n - 1];
            if (!(last == ' ' || last == '\n' || last == '\t' || last == '\r')) {
                // only add a single space if replacement doesn't already start with whitespace
                if (!isspace((unsigned char)repl[rstart])) fputc(' ', tf2);
            }
        }
        if (rend > rstart) write_with_delimiter_spaces(tf2, repl + rstart, rend - rstart);
        fclose(tf2);
        replaced = 1;
        idx++;
    }

    free(data);

    if (!replaced || sidx < 0 || sidx > idx) {
        remove(tmppath);
        snprintf(errbuf, errlen, "Sentence index out of range");
        return -1;
    }

    // Atomically replace
    if (rename(tmppath, filepath) != 0) {
        remove(tmppath);
        snprintf(errbuf, errlen, "Rename failed");
        return -1;
    }
    return 0;
}

int ss_write_replace_sentence(const char* filename, int sidx, const char* repl, char* errbuf, size_t errlen) {
    if (!is_valid_filename(filename)) { snprintf(errbuf, errlen, "Invalid filename"); return -1; }
    if (ensure_dir(STORAGE_ROOT) != 0) { snprintf(errbuf, errlen, "Storage dir error"); return -1; }
    char path[512]; snprintf(path, sizeof(path), STORAGE_ROOT "/%s", filename);
    struct stat st;
    if (stat(path, &st) != 0 || !S_ISREG(st.st_mode)) {
        snprintf(errbuf, errlen, "Not found");
        return -1;
    }
    // Snapshot for UNDO before making changes (best-effort)
    (void)undo_snapshot(filename, path);
    int rc = ss_write_replace_sentence_impl(path, sidx, repl, errbuf, errlen);
    if (rc == 0) {
        // touch metadata 'updated'
        char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", filename);
        FILE* mf = fopen(meta, "a");
        if (mf) { time_t now = time(NULL); fprintf(mf, "updated:%lld\n", (long long)now); fclose(mf); }
    }
    return rc;
}

static int ss_write_insert_sentence_impl(const char* filepath, int insert_idx, const char* repl, char* errbuf, size_t errlen) {
    if (insert_idx < 0) { snprintf(errbuf, errlen, "Bad index"); return -1; }
    FILE* f = fopen(filepath, "rb");
    if (!f) { snprintf(errbuf, errlen, "Open failed"); return -1; }
    if (fseek(f, 0, SEEK_END) != 0) { fclose(f); snprintf(errbuf, errlen, "Seek failed"); return -1; }
    long sz = ftell(f);
    if (sz < 0) { fclose(f); snprintf(errbuf, errlen, "Tell failed"); return -1; }
    rewind(f);
    char* data = (char*)malloc((size_t)sz + 1);
    if (!data) { fclose(f); snprintf(errbuf, errlen, "OOM"); return -1; }
    size_t rd = fread(data, 1, (size_t)sz, f);
    fclose(f);
    data[rd] = '\0';

    char tmppath[600]; snprintf(tmppath, sizeof(tmppath), "%s.tmp", filepath);
    FILE* tf = fopen(tmppath, "wb");
    if (!tf) { free(data); snprintf(errbuf, errlen, "Tmp open failed"); return -1; }

    size_t i = 0, n = rd; int idx = 0; int inserted = 0; int wrote_any = 0;
    while (i < n) {
        size_t start = i;
        while (i < n && !parse_is_delim(data[i])) i++;
        if (i < n && parse_is_delim(data[i])) {
            i++;
            while (i < n && (data[i] == ' ' || data[i] == '\n' || data[i] == '\t' || data[i] == '\r')) i++;
        }
        size_t end = i;

        if (!inserted && idx == insert_idx - 1) {
            // write previous sentence without its trailing whitespace
            size_t ws_start = end;
            while (ws_start > start && (data[ws_start-1] == ' ' || data[ws_start-1] == '\n' || data[ws_start-1] == '\t' || data[ws_start-1] == '\r')) ws_start--;
            if (ws_start > start) fwrite(data + start, 1, ws_start - start, tf);
            // inserted sentence (trimmed), and only add one space between prev and inserted
            size_t rlen = strnlen(repl, 2048);
            size_t rstart = 0; while (rstart < rlen && isspace((unsigned char)repl[rstart])) rstart++;
            size_t rend = rlen; while (rend > rstart && isspace((unsigned char)repl[rend-1])) rend--;
            // Always emit a single separator space before inserted sentence
            fputc(' ', tf);
            if (rstart < rend) {
                write_with_delimiter_spaces(tf, repl + rstart, rend - rstart);
            }
            // original whitespace (between prev and next) now separates inserted and next
            if (end > ws_start) fwrite(data + ws_start, 1, end - ws_start, tf);
            inserted = 1;
        } else {
            // normal write-through
            if (end > start) {
                size_t start2 = start;
                if (!wrote_any) {
                    while (start2 < end && (data[start2] == ' ' || data[start2] == '\n' || data[start2] == '\t' || data[start2] == '\r')) start2++;
                }
                if (end > start2) { fwrite(data + start2, 1, end - start2, tf); wrote_any = 1; }
            }
        }
        idx++;
    }

    if (!inserted) {
        if (insert_idx == 0) {
            size_t rlen = strnlen(repl, 2048);
            size_t rstart = 0; while (rstart < rlen && isspace((unsigned char)repl[rstart])) rstart++;
            size_t rend = rlen; while (rend > rstart && isspace((unsigned char)repl[rend-1])) rend--;
            if (rend > rstart) write_with_delimiter_spaces(tf, repl + rstart, rend - rstart);
            if (n > 0) {
                if (!(data[0] == ' ' || data[0] == '\n' || data[0] == '\t' || data[0] == '\r')) fputc(' ', tf);
            }
            if (n > 0) fwrite(data, 1, n, tf);
            inserted = 1;
        } else {
            if (insert_idx == idx) {
                size_t rlen = strnlen(repl, 2048);
                size_t rstart = 0; while (rstart < rlen && isspace((unsigned char)repl[rstart])) rstart++;
                size_t rend = rlen; while (rend > rstart && isspace((unsigned char)repl[rend-1])) rend--;
                if (n > 0 && rstart < rend) {
                    char last = data[n-1];
                    if (!(last == ' ' || last == '\n' || last == '\t' || last == '\r')) {
                        if (!isspace((unsigned char)repl[rstart])) fputc(' ', tf);
                    }
                }
                if (rend > rstart) write_with_delimiter_spaces(tf, repl + rstart, rend - rstart);
                inserted = 1;
            }
        }
    }

    free(data);
    fclose(tf);

    if (!inserted) { remove(tmppath); snprintf(errbuf, errlen, "Insert index out of range"); return -1; }
    if (rename(tmppath, filepath) != 0) { remove(tmppath); snprintf(errbuf, errlen, "Rename failed"); return -1; }
    return 0;
}

int ss_write_insert_sentence(const char* filename, int insert_idx, const char* repl, char* errbuf, size_t errlen) {
    if (!is_valid_filename(filename)) { snprintf(errbuf, errlen, "Invalid filename"); return -1; }
    if (ensure_dir(STORAGE_ROOT) != 0) { snprintf(errbuf, errlen, "Storage dir error"); return -1; }
    char path[512]; snprintf(path, sizeof(path), STORAGE_ROOT "/%s", filename);
    struct stat st; if (stat(path, &st) != 0 || !S_ISREG(st.st_mode)) { snprintf(errbuf, errlen, "Not found"); return -1; }
    // Snapshot for UNDO before making changes (best-effort)
    (void)undo_snapshot(filename, path);
    int rc = ss_write_insert_sentence_impl(path, insert_idx, repl, errbuf, errlen);
    if (rc == 0) {
        char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", filename);
        FILE* mf = fopen(meta, "a"); if (mf) { time_t now = time(NULL); fprintf(mf, "updated:%lld\n", (long long)now); fclose(mf); }
    }
    return rc;
}
