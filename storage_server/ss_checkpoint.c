#include "ss_checkpoint.h"
#include "ss_helpers.h"
#include "ss_locks.h"
#include "../common/common.h"
#include <stdio.h>
#include <string.h>
#include <ctype.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <dirent.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

int ss_checkpoint_create_do(const MsgCheckpointCreate* msg, char* errbuf, size_t errlen) {
    if (!is_valid_filename(msg->filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    size_t tlen = strnlen(msg->tag, sizeof(msg->tag));
    if (tlen == 0 || tlen > 64) { snprintf(errbuf, errlen, "Invalid tag length"); return 400; }
    int tag_ok = 1; 
    for (size_t i=0; i<tlen; i++){
        char c=msg->tag[i]; 
        if(!(isalnum((unsigned char)c) || c=='-' || c=='_')){ tag_ok=0; break; }
    }
    if (!tag_ok) { snprintf(errbuf, errlen, "Invalid tag chars"); return 400; }
    
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg->filename);
    FILE* mf = fopen(meta, "r"); 
    if (!mf) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char owner[MAX_USERNAME_LEN] = {0}; char writers[1024] = {0}; char line[2048];
    while(fgets(line, sizeof(line), mf)) {
        if(strncmp(line, "owner:", 6) == 0){ sscanf(line+6, "%63s", owner); }
        else if(strncmp(line, "writers:", 8) == 0){ strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(writers);
    
    if (!( (owner[0] && msg->requester[0] && strncmp(owner, msg->requester, MAX_USERNAME_LEN)==0) || list_contains(writers, msg->requester) )) {
        snprintf(errbuf, errlen, "Write access denied");
        return 403;
    }
    
    if (sentence_lock_any_for_file(msg->filename)) { snprintf(errbuf, errlen, "Active write lock"); return 423; }
    
    char chkroot[512]; snprintf(chkroot, sizeof(chkroot), STORAGE_ROOT "/.checkpoints");
    if(ensure_dir(STORAGE_ROOT)!=0 || ensure_dir(chkroot)!=0){ snprintf(errbuf, errlen, "Storage dir error"); return 500; }
    char filedir[512]; snprintf(filedir, sizeof(filedir), STORAGE_ROOT "/.checkpoints/%s", msg->filename);
    if(ensure_dir(filedir)!=0){ snprintf(errbuf, errlen, "Checkpoint dir error"); return 500; }
    
    char srcpath[512]; snprintf(srcpath, sizeof(srcpath), STORAGE_ROOT "/%s", msg->filename);
    FILE* src = fopen(srcpath, "rb");
    if (!src) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char dstpath[700]; snprintf(dstpath, sizeof(dstpath), "%s/%s", filedir, msg->tag);
    if (file_exists(dstpath)) { fclose(src); snprintf(errbuf, errlen, "Tag exists"); return 409; }
    
    FILE* dst = fopen(dstpath, "wb");
    if (!dst) { fclose(src); snprintf(errbuf, errlen, "Open checkpoint failed"); return 500; }
    
    char buf[4096]; size_t n;
    while((n = fread(buf, 1, sizeof(buf), src)) > 0) {
        if(fwrite(buf, 1, n, dst) != n) {
            fclose(src); fclose(dst);
            snprintf(errbuf, errlen, "Write checkpoint failed");
            return 500;
        }
    }
    fclose(src); fclose(dst);
    return 0;
}

int ss_checkpoint_list_do(const MsgCheckpointList* msg, MsgCheckpointListResponse* resp, char* errbuf, size_t errlen) {
    if (!is_valid_filename(msg->filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg->filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char owner[MAX_USERNAME_LEN] = {0}; char readers[1024] = {0}; char writers[1024] = {0}; char line[2048];
    while(fgets(line, sizeof(line), mf)) {
        if(strncmp(line, "owner:", 6) == 0){ sscanf(line+6, "%63s", owner); }
        else if(strncmp(line, "readers:", 8) == 0){ strncpy(readers, line+8, sizeof(readers)-1); }
        else if(strncmp(line, "writers:", 8) == 0){ strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(readers); trim_both(writers);
    
    if (!( (owner[0] && msg->requester[0] && strncmp(owner, msg->requester, MAX_USERNAME_LEN)==0) || list_contains(readers, msg->requester) || list_contains(writers, msg->requester) )) {
        snprintf(errbuf, errlen, "Unauthorized");
        return 403;
    }
    
    char filedir[512]; snprintf(filedir, sizeof(filedir), STORAGE_ROOT "/.checkpoints/%s", msg->filename);
    memset(resp, 0, sizeof(*resp));
    DIR* d = opendir(filedir);
    if (d) {
        struct dirent* ent; size_t pos = 0;
        while((ent = readdir(d)) != NULL) {
            if(strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
            size_t ln = strlen(ent->d_name);
            if(pos + ln + 1 < sizeof(resp->tags)) {
                memcpy(resp->tags + pos, ent->d_name, ln);
                pos += ln;
                resp->tags[pos++] = '\n';
            }
        }
        closedir(d);
    }
    return 0;
}

int ss_checkpoint_view_do(const MsgCheckpointView* msg, long long* size_out, char* path_out, size_t path_sz, char* errbuf, size_t errlen) {
    if (!is_valid_filename(msg->filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    size_t tlen = strnlen(msg->tag, sizeof(msg->tag));
    if (tlen == 0 || tlen > 64) { snprintf(errbuf, errlen, "Invalid tag"); return 400; }
    int tag_ok = 1;
    for (size_t i=0; i<tlen; i++) {
        char c = msg->tag[i];
        if (!(isalnum((unsigned char)c) || c=='-' || c=='_')) { tag_ok=0; break; }
    }
    if (!tag_ok) { snprintf(errbuf, errlen, "Invalid tag chars"); return 400; }
    
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg->filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char owner[MAX_USERNAME_LEN] = {0}; char readers[1024] = {0}; char writers[1024] = {0}; char line[2048];
    while(fgets(line, sizeof(line), mf)) {
        if(strncmp(line, "owner:", 6) == 0){ sscanf(line+6, "%63s", owner); }
        else if(strncmp(line, "readers:", 8) == 0){ strncpy(readers, line+8, sizeof(readers)-1); }
        else if(strncmp(line, "writers:", 8) == 0){ strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(readers); trim_both(writers);
    
    if (!( (owner[0] && msg->requester[0] && strncmp(owner, msg->requester, MAX_USERNAME_LEN)==0) || list_contains(readers, msg->requester) || list_contains(writers, msg->requester) )) {
        snprintf(errbuf, errlen, "Unauthorized");
        return 403;
    }
    
    snprintf(path_out, path_sz, STORAGE_ROOT "/.checkpoints/%s/%s", msg->filename, msg->tag);
    struct stat st;
    if (stat(path_out, &st) != 0 || !S_ISREG(st.st_mode)) {
        snprintf(errbuf, errlen, "Checkpoint not found");
        return 404;
    }
    
    *size_out = (long long)st.st_size;
    return 0;
}

int ss_checkpoint_revert_do(const MsgCheckpointRevert* msg, char* errbuf, size_t errlen) {
    if (!is_valid_filename(msg->filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    size_t tlen = strnlen(msg->tag, sizeof(msg->tag));
    if (tlen == 0 || tlen > 64) { snprintf(errbuf, errlen, "Invalid tag"); return 400; }
    int tag_ok = 1;
    for (size_t i=0; i<tlen; i++) {
        char c = msg->tag[i];
        if (!(isalnum((unsigned char)c) || c=='-' || c=='_')) { tag_ok=0; break; }
    }
    if (!tag_ok) { snprintf(errbuf, errlen, "Invalid tag chars"); return 400; }
    
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg->filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char owner[MAX_USERNAME_LEN] = {0}; char writers[1024] = {0}; char line[2048];
    while(fgets(line, sizeof(line), mf)) {
        if(strncmp(line, "owner:", 6) == 0){ sscanf(line+6, "%63s", owner); }
        else if(strncmp(line, "writers:", 8) == 0){ strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(writers);
    
    if (!( (owner[0] && msg->requester[0] && strncmp(owner, msg->requester, MAX_USERNAME_LEN)==0) || list_contains(writers, msg->requester) )) {
        snprintf(errbuf, errlen, "Write access denied");
        return 403;
    }
    
    if (sentence_lock_any_for_file(msg->filename)) { snprintf(errbuf, errlen, "Active write lock"); return 423; }
    
    char chkpath[700]; snprintf(chkpath, sizeof(chkpath), STORAGE_ROOT "/.checkpoints/%s/%s", msg->filename, msg->tag);
    struct stat st;
    if (stat(chkpath, &st) != 0 || !S_ISREG(st.st_mode)) { snprintf(errbuf, errlen, "Checkpoint not found"); return 404; }
    
    char content[512]; snprintf(content, sizeof(content), STORAGE_ROOT "/%s", msg->filename);
    FILE* src = fopen(chkpath, "rb");
    if (!src) { snprintf(errbuf, errlen, "Open failed"); return 500; }
    char tmppath[700]; snprintf(tmppath, sizeof(tmppath), "%s.tmp", content);
    FILE* dst = fopen(tmppath, "wb");
    if (!dst) { fclose(src); snprintf(errbuf, errlen, "Tmp failed"); return 500; }
    
    char buf[4096]; size_t n;
    while((n = fread(buf, 1, sizeof(buf), src)) > 0) {
        if (fwrite(buf, 1, n, dst) != n) {
            fclose(src); fclose(dst); remove(tmppath);
            snprintf(errbuf, errlen, "Write failed");
            return 500;
        }
    }
    fclose(src); fclose(dst);
    if (rename(tmppath, content) != 0) { remove(tmppath); snprintf(errbuf, errlen, "Replace failed"); return 500; }
    
    // Update metadata
    char owner_k[MAX_USERNAME_LEN] = {0}; long long created_k = 0; long long accessed_keep = 0;
    char readers_k[1024] = {0}, writers_k[1024] = {0};
    FILE* mfr = fopen(meta, "r");
    if (mfr) {
        char lb[2048];
        while(fgets(lb, sizeof(lb), mfr)) {
            if(strncmp(lb, "owner:", 6) == 0){ sscanf(lb+6, "%63s", owner_k); }
            else if(strncmp(lb, "created:", 8) == 0){ sscanf(lb+8, "%lld", &created_k); }
            else if(strncmp(lb, "accessed:", 9) == 0){ long long t=0; if(sscanf(lb+9, "%lld", &t)==1 && t>accessed_keep) accessed_keep=t; }
            else if(strncmp(lb, "readers:", 8) == 0){ strncpy(readers_k, lb+8, sizeof(readers_k)-1); }
            else if(strncmp(lb, "writers:", 8) == 0){ strncpy(writers_k, lb+8, sizeof(writers_k)-1); }
        }
        fclose(mfr);
        trim_both(readers_k); trim_both(writers_k);
    }
    FILE* mfw = fopen(meta, "w");
    if (mfw) {
        time_t now = time(NULL);
        fprintf(mfw, "owner:%s\ncreated:%lld\nupdated:%lld\n", owner_k, created_k, (long long)now);
        if (accessed_keep > 0) fprintf(mfw, "accessed:%lld\n", accessed_keep);
        fprintf(mfw, "readers:%s%s\n", (readers_k[0]?" ":""), readers_k);
        fprintf(mfw, "writers:%s%s\n", (writers_k[0]?" ":""), writers_k);
        fclose(mfw);
    }
    return 0;
}
