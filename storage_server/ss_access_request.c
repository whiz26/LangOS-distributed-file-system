#include "ss_access_request.h"
#include "ss_helpers.h"
#include "../common/common.h"
#include <stdio.h>
#include <string.h>
#include <dirent.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

int ss_access_request_create_do(const MsgAccessRequestCreate* msg, char* errbuf, size_t errlen) {
    if (!is_valid_filename(msg->filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    if (msg->requester[0] == '\0') { snprintf(errbuf, errlen, "Unauthorized"); return 403; }
    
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
    
    if ( (owner[0] && strncmp(owner, msg->requester, MAX_USERNAME_LEN)==0) || list_contains(readers, msg->requester) || list_contains(writers, msg->requester) ) {
        snprintf(errbuf, errlen, "Already has access");
        return 409; 
    }
    
    char rdir[512];
    if (ensure_requests_dir_for(msg->filename, rdir, sizeof(rdir)) != 0) {
        snprintf(errbuf, errlen, "Dir error");
        return 500;
    }
    
    char rpath[700]; snprintf(rpath, sizeof(rpath), "%s/%s.req", rdir, msg->requester);
    if (file_exists(rpath)) { snprintf(errbuf, errlen, "Request exists"); return 409; }
    
    FILE* rf = fopen(rpath, "w");
    if (!rf) { snprintf(errbuf, errlen, "Create failed"); return 500; }
    fprintf(rf, "%s\n", msg->want_write ? "WRITE" : "READ");
    fclose(rf);
    return 0;
}

int ss_access_request_list_do(const MsgAccessRequestList* msg, MsgAccessRequestListResp* resp, char* errbuf, size_t errlen) {
    if (!is_valid_filename(msg->filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg->filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char owner[MAX_USERNAME_LEN] = {0}; char line[2048];
    while(fgets(line, sizeof(line), mf)) {
        if(strncmp(line, "owner:", 6) == 0){ sscanf(line+6, "%63s", owner); break; }
    }
    fclose(mf);
    
    if (!(owner[0] && msg->requester[0] && strncmp(owner, msg->requester, MAX_USERNAME_LEN)==0)) {
        snprintf(errbuf, errlen, "Only owner");
        return 403;
    }
    
    memset(resp, 0, sizeof(*resp));
    char rdir[512];
    if (ensure_requests_dir_for(msg->filename, rdir, sizeof(rdir)) != 0) {
        return 0; // Empty list if no dir
    }
    
    DIR* d = opendir(rdir);
    size_t pos = 0;
    if (d) {
        struct dirent* ent;
        while((ent = readdir(d)) != NULL) {
            if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
            size_t elen = strlen(ent->d_name);
            if (elen > 4 && strcmp(ent->d_name + elen - 4, ".req") == 0) {
                char user[MAX_USERNAME_LEN] = {0};
                size_t ulen = elen - 4;
                if (ulen >= MAX_USERNAME_LEN) ulen = MAX_USERNAME_LEN - 1;
                memcpy(user, ent->d_name, ulen);
                
                char fpath[700]; snprintf(fpath, sizeof(fpath), "%s/%s", rdir, ent->d_name);
                FILE* rf = fopen(fpath, "r");
                if (rf) {
                    char typ[16] = {0};
                    if (fgets(typ, sizeof(typ), rf)) {
                        typ[strcspn(typ, "\r\n")] = 0;
                        char linebuf[256];
                        snprintf(linebuf, sizeof(linebuf), "%s\t%s\n", user, strcmp(typ, "WRITE")==0 ? "WRITE" : "READ");
                        size_t ln = strlen(linebuf);
                        if (pos + ln < sizeof(resp->requests)) {
                            memcpy(resp->requests + pos, linebuf, ln);
                            pos += ln;
                        }
                    }
                    fclose(rf);
                }
            }
        }
        closedir(d);
    }
    return 0;
}

int ss_access_request_respond_do(const MsgAccessRequestRespond* msg, char* errbuf, size_t errlen) {
    if (!is_valid_filename(msg->filename)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    
    char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg->filename);
    FILE* mf = fopen(meta, "r");
    if (!mf) { snprintf(errbuf, errlen, "File not found"); return 404; }
    
    char owner[MAX_USERNAME_LEN] = {0};
    long long created = 0, updated = 0, accessed_keep = 0;
    char readers[1024] = {0}, writers[1024] = {0}; char line[2048];
    while(fgets(line, sizeof(line), mf)) {
        if(strncmp(line, "owner:", 6) == 0){ sscanf(line+6, "%63s", owner); }
        else if(strncmp(line, "created:", 8) == 0){ sscanf(line+8, "%lld", &created); }
        else if(strncmp(line, "updated:", 8) == 0){ sscanf(line+8, "%lld", &updated); }
        else if(strncmp(line, "accessed:", 9) == 0){ long long t=0; if(sscanf(line+9, "%lld", &t)==1){ if(t>accessed_keep) accessed_keep=t; } }
        else if(strncmp(line, "readers:", 8) == 0){ strncpy(readers, line+8, sizeof(readers)-1); }
        else if(strncmp(line, "writers:", 8) == 0){ strncpy(writers, line+8, sizeof(writers)-1); }
    }
    fclose(mf);
    trim_both(readers); trim_both(writers);
    
    if (!(owner[0] && msg->requester[0] && strncmp(owner, msg->requester, MAX_USERNAME_LEN)==0)) {
        snprintf(errbuf, errlen, "Only owner");
        return 403;
    }
    
    char rdir[512];
    if (ensure_requests_dir_for(msg->filename, rdir, sizeof(rdir)) != 0) {
        snprintf(errbuf, errlen, "No requests");
        return 404;
    }
    char rpath[700]; snprintf(rpath, sizeof(rpath), "%s/%s.req", rdir, msg->target);
    if (!file_exists(rpath)) { snprintf(errbuf, errlen, "Request not found"); return 404; }
    
    if (msg->approve) {
        if (msg->grant_write) {
            if (!list_contains(writers, msg->target)) list_append(writers, sizeof(writers), msg->target);
            if (!list_contains(readers, msg->target)) list_append(readers, sizeof(readers), msg->target);
        } else {
            if (!list_contains(readers, msg->target) && !list_contains(writers, msg->target)) {
                list_append(readers, sizeof(readers), msg->target);
            }
        }
        
        time_t now = time(NULL); updated = (long long)now;
        FILE* mw = fopen(meta, "w");
        if (!mw) { snprintf(errbuf, errlen, "Meta write failed"); return 500; }
        
        fprintf(mw, "owner:%s\ncreated:%lld\nupdated:%lld\n", owner, created, updated);
        if (accessed_keep > 0) fprintf(mw, "accessed:%lld\n", accessed_keep);
        fprintf(mw, "readers:%s%s\n", (readers[0]?" ":""), readers);
        fprintf(mw, "writers:%s%s\n", (writers[0]?" ":""), writers);
        fclose(mw);
    }
    
    remove(rpath); // remove request regardless of approve/deny
    return 0;
}
