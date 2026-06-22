#include "ss_nm_handler.h"
#include "ss_helpers.h"
#include "ss_locks.h"
#include "ss_file_ops.h"
#include "ss_acl.h"
#include "ss_undo.h"
#include "ss_trash.h"
#include "ss_checkpoint.h"
#include "ss_access_request.h"
#include "../common/common.h"
#include "../protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <dirent.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

static void nm_send_error(int nm_socket, int code, const char* msg) {
    MsgHeader h = {0};
    MsgError e = {0};
    h.command = CMD_ERROR;
    h.payload_size = sizeof(MsgError);
    e.code = code;
    strncpy(e.message, msg ? msg : "error", sizeof(e.message)-1);
    LOGE_SS("Sending ERROR to NM (%d): %s\n", code, e.message);
    send_all(nm_socket, &h, sizeof(h));
    send_all(nm_socket, &e, sizeof(e));
}

void* listen_to_nm(void* arg) {
    int nm_socket = *(int*)arg;
    MsgHeader header;

    while (true) {
        if (!recv_all(nm_socket, &header, sizeof(MsgHeader))) {
            LOGE_SS("Connection to Name Server lost! Exiting.\n");
            exit(EXIT_FAILURE);
        }

        LOG_SS("[NM] Received command %d (payload=%d)\n", header.command, header.payload_size);

        switch (header.command) {
            case CMD_READ_FILE: {
                if (header.payload_size != sizeof(MsgReadFile)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgReadFile req; if (!recv_all(nm_socket, &req, sizeof(req))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                if (!is_valid_filename(req.filename)) { nm_send_error(nm_socket, 400, "Invalid filename"); break; }
                
                if (!ss_check_read_access(req.filename, req.requester)) {
                    nm_send_error(nm_socket, 403, "Unauthorized");
                    break;
                }
                
                char path[512]; snprintf(path, sizeof(path), STORAGE_ROOT "/%s", req.filename);
                struct stat st; if (stat(path, &st) != 0 || !S_ISREG(st.st_mode)) { nm_send_error(nm_socket, 404, "Not found"); break; }
                FILE* f = fopen(path, "rb"); if (!f) { nm_send_error(nm_socket, 500, "Open failed"); break; }
                
                MsgHeader rh = { .command = CMD_ACK, .payload_size = (int)st.st_size };
                LOG_SS("[NM] READ ACK size=%d for '%s' requester='%s'\n", rh.payload_size, req.filename, req.requester);
                if (!send_all(nm_socket, &rh, sizeof(rh))) { fclose(f); break; }
                
                char buf[4096]; size_t remaining = (size_t)st.st_size;
                while (remaining > 0) {
                    size_t to_read = remaining > sizeof(buf) ? sizeof(buf) : remaining;
                    size_t nr = fread(buf, 1, to_read, f);
                    if (nr == 0) break;
                    if (!send_all(nm_socket, buf, nr)) { remaining = 0; break; }
                    remaining -= nr;
                }
                fclose(f);
                
                char meta_path[512]; snprintf(meta_path, sizeof(meta_path), STORAGE_ROOT "/%s.meta", req.filename);
                FILE* mf_acc = fopen(meta_path, "a");
                if (mf_acc) { time_t now = time(NULL); fprintf(mf_acc, "accessed:%lld\n", (long long)now); fclose(mf_acc); }
                break;
            }
            case CMD_CLEAR_FILE: {
                if (header.payload_size != sizeof(MsgClearFile)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgClearFile msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                if (!is_valid_filename(msg.filename)) { nm_send_error(nm_socket, 400, "Invalid filename"); break; }
                
                if (sentence_lock_any_for_file(msg.filename)) { LOGE_SS("[NM] CLEAR denied due to active lock '%s' requester='%s'\n", msg.filename, msg.requester); nm_send_error(nm_socket, 423, "File has active write lock"); break; }
                
                if (!ss_check_write_access(msg.filename, msg.requester)) {
                    nm_send_error(nm_socket, 403, "Write access denied");
                    break;
                }
                
                char path[512]; snprintf(path, sizeof(path), STORAGE_ROOT "/%s", msg.filename);
                struct stat st; if (stat(path, &st) != 0 || !S_ISREG(st.st_mode)) { nm_send_error(nm_socket, 404, "File not found"); break; }
                
                (void)undo_snapshot(msg.filename, path);
                
                FILE* f = fopen(path, "wb"); if (!f) { nm_send_error(nm_socket, 500, "Open failed"); break; }
                fclose(f);
                
                char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg.filename);
                FILE* mf = fopen(meta, "a"); if (mf) { fprintf(mf, "updated:%lld\n", (long long)time(NULL)); fclose(mf); }
                
                MsgHeader ack = (MsgHeader){ .command = CMD_ACK, .payload_size = 0 };
                LOG_SS("[NM] CLEAR ACK '%s' by '%s'\n", msg.filename, msg.requester);
                send_all(nm_socket, &ack, sizeof(ack));
                break;
            }
            case CMD_CREATE_FILE: {
                if (header.payload_size != sizeof(MsgCreateFile)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgCreateFile msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char err[256] = {0};
                int rc = ss_create_file_do(&msg, err, sizeof(err));
                if (rc == 0) {
                    LOG_SS("Created file '%s' for owner '%s'\n", msg.filename, msg.owner);
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    LOGE_SS("CREATE failed for '%s': %s\n", msg.filename, err);
                    nm_send_error(nm_socket, 409, err[0] ? err : "CREATE failed");
                }
                break;
            }
            case CMD_DELETE_FILE: {
                if (header.payload_size != sizeof(MsgDeleteFile)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgDeleteFile msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                if (sentence_lock_any_for_file(msg.filename)) {
                    nm_send_error(nm_socket, 423, "File has active write lock");
                    break;
                }
                
                char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", msg.filename);
                FILE* mf = fopen(meta, "r");
                if (!mf) { nm_send_error(nm_socket, 404, "File not found"); break; }
                char owner[MAX_USERNAME_LEN] = {0}; char line[1024];
                while (fgets(line, sizeof(line), mf)) {
                    if (strncmp(line, "owner:", 6) == 0) { sscanf(line+6, "%63s", owner); break; }
                }
                fclose(mf);
                
                if (!(owner[0] && msg.requester[0] && strncmp(owner, msg.requester, MAX_USERNAME_LEN)==0)) {
                    nm_send_error(nm_socket, 403, "Only owner can delete");
                    break;
                }
                
                int rc = ss_delete_file_do(msg.filename);
                if (rc == 0) {
                    LOG_SS("Moved file '%s' to trash for owner '%s'\n", msg.filename, owner);
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    LOGE_SS("DELETE failed for '%s'\n", msg.filename);
                    nm_send_error(nm_socket, 404, "DELETE failed");
                }
                break;
            }
            case CMD_ADD_ACCESS:
            case CMD_REM_ACCESS: {
                if (header.payload_size != sizeof(MsgAccessChange)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgAccessChange msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char err[256] = {0};
                int rc = ss_change_access(msg.filename, msg.requester, msg.target, msg.is_writer, (header.command == CMD_ADD_ACCESS), err, sizeof(err));
                if (rc == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, rc, err[0] ? err : "Access change failed");
                }
                break;
            }
            case CMD_SS_LIST_FILES: {
                if (header.payload_size > 0) {
                    char drain[512]; size_t remaining = header.payload_size;
                    while (remaining > 0) { size_t chunk = remaining > sizeof(drain) ? sizeof(drain) : remaining; if (!recv_all(nm_socket, drain, chunk)) break; remaining -= chunk; }
                }
                
                MsgSSFileListResponse resp = {0};
                size_t pos = 0, cap = sizeof(resp.files);
                DIR* d = opendir(STORAGE_ROOT);
                if (d) {
                    struct dirent* ent;
                    while ((ent = readdir(d)) != NULL) {
                        const char* name = ent->d_name;
                        if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0) continue;
                        if (strcmp(name, ".undo") == 0 || strcmp(name, ".trash") == 0 || strcmp(name, ".checkpoints") == 0 || strcmp(name, ".requests") == 0) continue;
                        size_t nlen = strlen(name);
                        if (nlen > 5 && strcmp(name + nlen - 5, ".meta") == 0) continue;

                        int n = snprintf(resp.files + pos, (pos < cap ? cap - pos : 0), "%s\n", name);
                        if (n <= 0) break;
                        if ((size_t)n >= (cap - pos)) { pos = cap - 1; break; }
                        pos += (size_t)n;
                    }
                    closedir(d);
                }
                
                MsgHeader h = { .command = CMD_SS_LIST_FILES_RESP, .payload_size = sizeof(resp) };
                send_all(nm_socket, &h, sizeof(h));
                send_all(nm_socket, &resp, sizeof(resp));
                break;
            }
            case CMD_INFO: {
                if (header.payload_size != sizeof(MsgInfoRequest)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgInfoRequest req; if (!recv_all(nm_socket, &req, sizeof(req))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                if (!is_valid_filename(req.filename)) { nm_send_error(nm_socket, 400, "Invalid filename"); break; }
                
                char meta[512]; snprintf(meta, sizeof(meta), STORAGE_ROOT "/%s.meta", req.filename);
                FILE* mf = fopen(meta, "r"); if (!mf) { nm_send_error(nm_socket, 404, "File not found"); break; }
                char owner[MAX_USERNAME_LEN] = {0}; long long created=0, updated=0, accessed_meta=0;
                char readers[1024] = {0}, writers[1024] = {0}; char line[2048];
                while (fgets(line, sizeof(line), mf)) {
                    if (strncmp(line, "owner:", 6) == 0) { sscanf(line+6, "%63s", owner); }
                    else if (strncmp(line, "created:", 8) == 0) { sscanf(line+8, "%lld", &created); }
                    else if (strncmp(line, "updated:", 8) == 0) { sscanf(line+8, "%lld", &updated); }
                    else if (strncmp(line, "accessed:", 9) == 0) { sscanf(line+9, "%lld", &accessed_meta); }
                    else if (strncmp(line, "readers:", 8) == 0) { strncpy(readers, line+8, sizeof(readers)-1); }
                    else if (strncmp(line, "writers:", 8) == 0) { strncpy(writers, line+8, sizeof(writers)-1); }
                }
                fclose(mf);
                trim_both(readers); trim_both(writers);
                
                char path[512]; snprintf(path, sizeof(path), STORAGE_ROOT "/%s", req.filename);
                struct stat st; memset(&st, 0, sizeof(st)); int have_stat = (stat(path, &st) == 0);
                long long size_bytes = have_stat ? (long long)st.st_size : 0;
                long long last_access = have_stat ? (long long)st.st_atime : 0;
                if (accessed_meta > 0 && accessed_meta > last_access) last_access = accessed_meta;
                long long last_modified = have_stat ? (long long)st.st_mtime : 0;
                if (updated > 0 && updated > last_modified) last_modified = updated;
                
                long long chars_cnt = 0, words_cnt = 0;
                FILE* f = fopen(path, "rb");
                if (f) {
                    int in_word = 0; int c;
                    while ((c = fgetc(f)) != EOF) {
                        chars_cnt++;
                        if (c==' '||c=='\n'||c=='\t'||c=='\r'||c=='\f'||c=='\v') { if (in_word) { words_cnt++; in_word = 0; } }
                        else { in_word = 1; }
                    }
                    if (in_word) words_cnt++;
                    fclose(f);
                }
                
                MsgInfoResponse resp = {0};
                char created_buf[64]={0}, updated_buf[64]={0}, access_buf[64]={0}, mod_buf[64]={0};
                time_t cr=(time_t)created, up=(time_t)updated, ac=(time_t)last_access, mo=(time_t)last_modified;
                struct tm tmv;
                if (localtime_r(&cr, &tmv)) strftime(created_buf, sizeof(created_buf), "%Y-%m-%d %H:%M:%S", &tmv);
                if (localtime_r(&up, &tmv)) strftime(updated_buf, sizeof(updated_buf), "%Y-%m-%d %H:%M:%S", &tmv);
                if (localtime_r(&ac, &tmv)) strftime(access_buf, sizeof(access_buf), "%Y-%m-%d %H:%M:%S", &tmv);
                if (localtime_r(&mo, &tmv)) strftime(mod_buf, sizeof(mod_buf), "%Y-%m-%d %H:%M:%S", &tmv);
                
                snprintf(resp.info, sizeof(resp.info),
                         "filename: %s\nowner: %s\ncreated: %s (%lld)\nupdated: %s (%lld)\nsize: %lld\nwords: %lld\nchars: %lld\nlast_access: %s (%lld)\nlast_modified: %s (%lld)\nreaders: %s\nwriters: %s\n",
                         req.filename, owner[0]?owner:"",
                         created_buf[0]?created_buf:"", created,
                         updated_buf[0]?updated_buf:"", updated,
                         size_bytes, words_cnt, chars_cnt,
                         access_buf[0]?access_buf:"", last_access,
                         mod_buf[0]?mod_buf:"", last_modified,
                         readers[0]?readers:"", writers[0]?writers:"");
                         
                MsgHeader h = { .command = CMD_INFO_RESP, .payload_size = sizeof(resp) };
                send_all(nm_socket, &h, sizeof(h));
                send_all(nm_socket, &resp, sizeof(resp));
                break;
            }
            case CMD_UNDO: {
                if (header.payload_size != sizeof(MsgUndoRequest)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgUndoRequest req; if (!recv_all(nm_socket, &req, sizeof(req))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                if (!ss_check_write_access(req.filename, req.requester)) {
                    nm_send_error(nm_socket, 403, "Write access denied");
                    break;
                }
                
                if (sentence_lock_any_for_file(req.filename)) { nm_send_error(nm_socket, 423, "File has active write lock"); break; }
                
                char err[256] = {0};
                if (undo_restore_last(req.filename, err, sizeof(err)) == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, 404, err[0]?err:"No undo available");
                }
                break;
            }
            case CMD_TRASH_LIST: {
                if (header.payload_size != sizeof(MsgTrashList)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgTrashList msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                MsgTrashListResp resp;
                char errbuf[256] = {0};
                int rc = ss_trash_list_do(&msg, &resp, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader h = { .command = CMD_TRASH_LIST_RESP, .payload_size = sizeof(resp) };
                    send_all(nm_socket, &h, sizeof(h));
                    send_all(nm_socket, &resp, sizeof(resp));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "Trash list failed");
                }
                break;
            }
            case CMD_TRASH_RECOVER: {
                if (header.payload_size != sizeof(MsgTrashRecover)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgTrashRecover msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char errbuf[256] = {0};
                int rc = ss_trash_recover_do(&msg, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "Recover failed");
                }
                break;
            }
            case CMD_TRASH_EMPTY: {
                if (header.payload_size != sizeof(MsgTrashEmpty)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgTrashEmpty msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char errbuf[256] = {0};
                int rc = ss_trash_empty_do(&msg, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "Empty trash failed");
                }
                break;
            }
            case CMD_CHECKPOINT_CREATE: {
                if (header.payload_size != sizeof(MsgCheckpointCreate)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgCheckpointCreate msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char errbuf[256] = {0};
                int rc = ss_checkpoint_create_do(&msg, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "Create checkpoint failed");
                }
                break;
            }
            case CMD_CHECKPOINT_LIST: {
                if (header.payload_size != sizeof(MsgCheckpointList)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgCheckpointList msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                MsgCheckpointListResponse resp;
                char errbuf[256] = {0};
                int rc = ss_checkpoint_list_do(&msg, &resp, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader h = { .command = CMD_CHECKPOINT_LIST_RESP, .payload_size = sizeof(resp) };
                    send_all(nm_socket, &h, sizeof(h));
                    send_all(nm_socket, &resp, sizeof(resp));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "List checkpoints failed");
                }
                break;
            }
            case CMD_CHECKPOINT_VIEW: {
                if (header.payload_size != sizeof(MsgCheckpointView)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgCheckpointView msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char path_out[700] = {0};
                long long size_out = 0;
                char errbuf[256] = {0};
                int rc = ss_checkpoint_view_do(&msg, &size_out, path_out, sizeof(path_out), errbuf, sizeof(errbuf));
                if (rc == 0) {
                    FILE* f = fopen(path_out, "rb");
                    if (!f) { nm_send_error(nm_socket, 500, "Open failed"); break; }
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = (int)size_out };
                    if (!send_all(nm_socket, &ack, sizeof(ack))) { fclose(f); break; }
                    
                    char buf[4096]; size_t rem = (size_t)size_out;
                    while(rem > 0) {
                        size_t chunk = rem > sizeof(buf) ? sizeof(buf) : rem;
                        size_t nr = fread(buf, 1, chunk, f);
                        if (nr == 0 || !send_all(nm_socket, buf, nr)) break;
                        rem -= nr;
                    }
                    fclose(f);
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "View checkpoint failed");
                }
                break;
            }
            case CMD_CHECKPOINT_REVERT: {
                if (header.payload_size != sizeof(MsgCheckpointRevert)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgCheckpointRevert msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char errbuf[256] = {0};
                int rc = ss_checkpoint_revert_do(&msg, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "Revert checkpoint failed");
                }
                break;
            }
            case CMD_REQUEST_ACCESS: {
                if (header.payload_size != sizeof(MsgAccessRequestCreate)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgAccessRequestCreate msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char errbuf[256] = {0};
                int rc = ss_access_request_create_do(&msg, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "Create request failed");
                }
                break;
            }
            case CMD_LIST_REQUESTS: {
                if (header.payload_size != sizeof(MsgAccessRequestList)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgAccessRequestList msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                MsgAccessRequestListResp resp;
                char errbuf[256] = {0};
                int rc = ss_access_request_list_do(&msg, &resp, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader h = { .command = CMD_LIST_REQUESTS_RESP, .payload_size = sizeof(resp) };
                    send_all(nm_socket, &h, sizeof(h));
                    send_all(nm_socket, &resp, sizeof(resp));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "List requests failed");
                }
                break;
            }
            case CMD_RESPOND_REQUEST: {
                if (header.payload_size != sizeof(MsgAccessRequestRespond)) { nm_send_error(nm_socket, 400, "Bad payload size"); break; }
                MsgAccessRequestRespond msg; if (!recv_all(nm_socket, &msg, sizeof(msg))) { nm_send_error(nm_socket, 400, "Payload read failed"); break; }
                
                char errbuf[256] = {0};
                int rc = ss_access_request_respond_do(&msg, errbuf, sizeof(errbuf));
                if (rc == 0) {
                    MsgHeader ack = { .command = CMD_ACK, .payload_size = 0 };
                    send_all(nm_socket, &ack, sizeof(ack));
                } else {
                    nm_send_error(nm_socket, rc, errbuf[0] ? errbuf : "Respond request failed");
                }
                break;
            }
            default: {
                size_t rem = header.payload_size; char drain[512];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(nm_socket, drain, chunk)) break; rem -= chunk; }
                nm_send_error(nm_socket, 400, "Unknown command");
                break;
            }
        }
    }
    return NULL;
}
