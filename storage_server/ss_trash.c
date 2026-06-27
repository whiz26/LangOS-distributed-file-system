#include "ss_trash.h"
#include "ss_helpers.h"
#include <stdio.h>
#include <string.h>
#include <dirent.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

int ss_trash_list_do(const MsgTrashList* msg, MsgTrashListResp* resp, char* errbuf, size_t errlen) {
    char trash_dir[512]; 
    snprintf(trash_dir, sizeof(trash_dir), STORAGE_ROOT "/.trash/%s", msg->owner);
    
    memset(resp, 0, sizeof(*resp));
    DIR* d = opendir(trash_dir);
    size_t pos = 0, cap = sizeof(resp->files);
    if (d) {
        struct dirent* de; 
        while ((de = readdir(d)) != NULL) {
            const char* name = de->d_name; 
            if (strcmp(name, ".")==0 || strcmp(name, "..")==0) continue; 
            size_t nlen = strlen(name);
            if (nlen > 5 && strcmp(name + nlen - 5, ".meta") == 0) continue; // skip .meta entries
            
            int n = snprintf(resp->files + pos, (pos < cap ? cap - pos : 0), "%s\n", name);
            if (n <= 0) break; 
            if ((size_t)n >= (cap - pos)) { pos = cap - 1; break; } 
            pos += (size_t)n;
        }
        closedir(d);
    }
    return 0;
}

int ss_trash_recover_do(const MsgTrashRecover* msg, char* errbuf, size_t errlen) {
    char src_txt[1024], src_meta[1024];
    snprintf(src_txt, sizeof(src_txt), STORAGE_ROOT "/.trash/%s/%s", msg->owner, msg->filename);
    snprintf(src_meta, sizeof(src_meta), STORAGE_ROOT "/.trash/%s/%s.meta", msg->owner, msg->filename);
    
    const char* outname = (msg->newname[0] ? msg->newname : msg->filename);
    if (!is_valid_filename(outname)) { snprintf(errbuf, errlen, "Invalid filename"); return 400; }
    
    char dst_txt[1024], dst_meta[1024];
    snprintf(dst_txt, sizeof(dst_txt), STORAGE_ROOT "/%s", outname);
    snprintf(dst_meta, sizeof(dst_meta), STORAGE_ROOT "/%s.meta", outname);
    
    if (file_exists(dst_txt) || file_exists(dst_meta)) { snprintf(errbuf, errlen, "File already exists"); return 409; }
    if (ensure_dir(STORAGE_ROOT) != 0) { snprintf(errbuf, errlen, "Storage dir error"); return 500; }
    
    if (rename(src_txt, dst_txt) != 0) { snprintf(errbuf, errlen, "Not in trash"); return 404; }
    if (rename(src_meta, dst_meta) != 0) { 
        rename(dst_txt, src_txt); // rollback
        snprintf(errbuf, errlen, "Recover failed"); 
        return 500; 
    }
    
    FILE* mf = fopen(dst_meta, "a"); 
    if (mf) { 
        fprintf(mf, "recovered:%lld\n", (long long)time(NULL)); 
        fclose(mf);
    }                
    return 0;
}

int ss_trash_empty_do(const MsgTrashEmpty* msg, char* errbuf, size_t errlen) {
    char base[512]; 
    snprintf(base, sizeof(base), STORAGE_ROOT "/.trash/%s", msg->owner);
    int errs = 0; int acted = 0;
    
    if (msg->all) {
        DIR* d = opendir(base);
        if (d) {
            struct dirent* de; 
            while ((de=readdir(d))!=NULL) {
                const char* name = de->d_name; 
                if (strcmp(name, ".")==0 || strcmp(name, "..")==0) continue;
                size_t nlen = strlen(name); 
                if (nlen > 5 && strcmp(name + nlen - 5, ".meta") == 0) continue;
                
                char t1[1024], t2[1024]; 
                snprintf(t1, sizeof(t1), "%s/%s", base, name); 
                snprintf(t2, sizeof(t2), "%s/%s.meta", base, name);
                remove(t1); remove(t2); acted=1;
            }
            closedir(d);
        }
    } else if (msg->filename[0]) {
        char t1[1024], t2[1024]; 
        snprintf(t1, sizeof(t1), "%s/%s", base, msg->filename); 
        snprintf(t2, sizeof(t2), "%s/%s.meta", base, msg->filename);
        if (remove(t1)!=0) errs++; 
        if (remove(t2)!=0) errs++; 
        acted=1;
    }
    
    if (!acted) { snprintf(errbuf, errlen, "Nothing to remove"); return 404; }
    if (errs) { snprintf(errbuf, errlen, "Some items could not be removed"); return 500; }
    return 0;
}
