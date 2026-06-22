#include "ss_client_handler.h"
#include "ss_helpers.h"
#include "ss_locks.h"
#include "ss_sentence.h"
#include "ss_acl.h"
#include "../common/common.h"
#include "../protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <errno.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <sys/stat.h>
#include <time.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

static void send_error_to(int sock, int code, const char* msg) {
    MsgHeader h = {0};
    MsgError e = {0};
    h.command = CMD_ERROR;
    h.payload_size = sizeof(MsgError);
    e.code = code;
    strncpy(e.message, msg ? msg : "error", sizeof(e.message)-1);
    LOGE_SS("Sending ERROR to socket %d (%d): %s\n", sock, code, e.message);
    send_all(sock, &h, sizeof(h));
    send_all(sock, &e, sizeof(e));
}

void* handle_one_client(void* arg) {
    ClientSessionArgs* a = (ClientSessionArgs*)arg;
    int client_socket = a->client_socket;
    char peer_ip[INET_ADDRSTRLEN]; 
    strncpy(peer_ip, a->client_ip, sizeof(peer_ip)-1); 
    peer_ip[sizeof(peer_ip)-1] = '\0';
    int peer_port = a->client_port;
    free(a);

    while (true) {
        MsgHeader h;
        if (!recv_all(client_socket, &h, sizeof(h))) {
            break; // disconnected
        }
        LOG_SS("[CLIENT %s:%d fd=%d] Received command %d (payload=%d)\n", peer_ip, peer_port, client_socket, h.command, h.payload_size);

        switch (h.command) {
            case CMD_READ_FILE: {
                if (h.payload_size != (int)sizeof(MsgReadFile)) {
                    send_error_to(client_socket, 400, "Bad payload size");
                    size_t rem = h.payload_size; char drain[512];
                    while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(client_socket, drain, chunk)) break; rem -= chunk; }
                    continue;
                }
                MsgReadFile req;
                if (!recv_all(client_socket, &req, sizeof(req))) break;
                
                LOG_SS("[CLIENT %s:%d] READ request filename='%s' requester='%s'\n", peer_ip, peer_port, req.filename, req.requester);
                if (!is_valid_filename(req.filename)) {
                    send_error_to(client_socket, 400, "Invalid filename");
                    continue;
                }
                
                if (!ss_check_read_access(req.filename, req.requester)) {
                    send_error_to(client_socket, 403, "Unauthorized");
                    continue;
                }
                
                char path[512];
                snprintf(path, sizeof(path), STORAGE_ROOT "/%s", req.filename);
                struct stat st;
                if (stat(path, &st) != 0 || !S_ISREG(st.st_mode)) {
                    send_error_to(client_socket, 404, "Not found");
                    continue;
                }
                FILE* f = fopen(path, "rb");
                if (!f) { send_error_to(client_socket, 500, "Open failed"); continue; }
                
                MsgHeader rh = { .command = CMD_ACK, .payload_size = (int)st.st_size };
                LOG_SS("[CLIENT %s:%d] READ ACK size=%d for '%s'\n", peer_ip, peer_port, rh.payload_size, req.filename);
                if (!send_all(client_socket, &rh, sizeof(rh))) { fclose(f); break; }
                
                char buf[4096]; size_t remaining = (size_t)st.st_size;
                while (remaining > 0) {
                    size_t to_read = remaining > sizeof(buf) ? sizeof(buf) : remaining;
                    size_t nr = fread(buf, 1, to_read, f);
                    if (nr == 0) break;
                    if (!send_all(client_socket, buf, nr)) { remaining = 0; break; }
                    remaining -= nr;
                }
                fclose(f);
                
                // Record access time
                char meta_path[512]; snprintf(meta_path, sizeof(meta_path), STORAGE_ROOT "/%s.meta", req.filename);
                FILE* mf_acc = fopen(meta_path, "a");
                if (mf_acc) { time_t now = time(NULL); fprintf(mf_acc, "accessed:%lld\n", (long long)now); fclose(mf_acc); }
                
                LOG_SS("[CLIENT %s:%d] Completed READ for '%s'\n", peer_ip, peer_port, req.filename);
                continue;
            }
            case CMD_WRITE_FILE: {
                if (h.payload_size != (int)sizeof(MsgWriteFile)) {
                    send_error_to(client_socket, 400, "Bad payload size");
                    size_t rem = h.payload_size; char drain[512];
                    while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(client_socket, drain, chunk)) break; rem -= chunk; }
                    continue;
                }
                MsgWriteFile req;
                if (!recv_all(client_socket, &req, sizeof(req))) break;
                
                LOG_SS("[CLIENT %s:%d] WRITE_FILE filename='%s' sidx=%d requester='%s'\n", peer_ip, peer_port, req.filename, req.sentence_index, req.requester);
                if (!is_valid_filename(req.filename) || req.sentence_index < 0) {
                    send_error_to(client_socket, 400, "Invalid arguments");
                    continue;
                }
                
                int used_idx = sentence_lock_find_for_owner(req.filename, client_socket);
                if (used_idx < 0) {
                    send_error_to(client_socket, 409, "No active lock for this file");
                    continue;
                }
                
                char repl_buf[2048];
                strncpy(repl_buf, req.replacement, sizeof(repl_buf)-1);
                repl_buf[sizeof(repl_buf)-1] = '\0';
                trim_both(repl_buf);
                
                int k = 0;
                if (!(strlen(repl_buf) == 1 && repl_buf[0] == '.')) {
                    k = count_sentences_in_text(repl_buf);
                } else {
                    k = 0;
                }
                int delta = k - 1;
                
                if (delta < 0 && sentence_lock_any_from(req.filename, used_idx + 1)) {
                    send_error_to(client_socket, 423, "Conflicts with other sentence locks");
                    continue;
                }
                
                char err[256] = {0};
                int wrc = ss_write_replace_sentence(req.filename, used_idx, req.replacement, err, sizeof(err));
                if (wrc == 0) {
                    if (delta != 0) {
                        sentence_lock_shift_from(req.filename, used_idx + 1, delta);
                    }
                    MsgHeader rh = { .command = CMD_ACK, .payload_size = 0 };
                    LOG_SS("[CLIENT %s:%d] WRITE_FILE ACK for '%s' used_idx=%d delta=%d\n", peer_ip, peer_port, req.filename, used_idx, delta);
                    if (!send_all(client_socket, &rh, sizeof(rh))) {
                        sentence_lock_release(req.filename, used_idx);
                        break;
                    }
                } else {
                    sentence_lock_release(req.filename, used_idx);
                    LOGE_SS("[CLIENT %s:%d] WRITE_FILE failed for '%s': %s\n", peer_ip, peer_port, req.filename, err);
                    send_error_to(client_socket, 500, err[0] ? err : "WRITE failed");
                }
                continue;
            }
            case CMD_WRITE_BEGIN: {
                if (h.payload_size != (int)sizeof(MsgWriteBegin)) {
                    send_error_to(client_socket, 400, "Bad payload size");
                    size_t rem = h.payload_size; char drain[512];
                    while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(client_socket, drain, chunk)) break; rem -= chunk; }
                    continue;
                }
                MsgWriteBegin req;
                if (!recv_all(client_socket, &req, sizeof(req))) break;
                
                LOG_SS("[CLIENT %s:%d] WRITE_BEGIN filename='%s' sidx=%d requester='%s'\n", peer_ip, peer_port, req.filename, req.sentence_index, req.requester);
                if (!is_valid_filename(req.filename) || req.sentence_index < 0) {
                    send_error_to(client_socket, 400, "Invalid arguments");
                    continue;
                }
                
                if (!ss_check_write_access(req.filename, req.requester)) {
                    send_error_to(client_socket, 403, "Write access denied");
                    continue;
                }
                
                if (sentence_lock_acquire_nowait_owner(req.filename, req.sentence_index, client_socket) != 0) {
                    send_error_to(client_socket, 423, "Sentence is locked");
                    continue;
                }
                
                MsgHeader rh = { .command = CMD_ACK, .payload_size = 0 };
                LOG_SS("[CLIENT %s:%d] WRITE_BEGIN ACK for '%s' sidx=%d\n", peer_ip, peer_port, req.filename, req.sentence_index);
                send_all(client_socket, &rh, sizeof(rh));
                continue;
            }
            case CMD_WRITE_DONE: {
                if (h.payload_size != (int)sizeof(MsgWriteDone)) {
                    send_error_to(client_socket, 400, "Bad payload size");
                    size_t rem = h.payload_size; char drain[512];
                    while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(client_socket, drain, chunk)) break; rem -= chunk; }
                    continue;
                }
                MsgWriteDone done;
                if (!recv_all(client_socket, &done, sizeof(done))) break;
                
                LOG_SS("[CLIENT %s:%d] WRITE_DONE filename='%s' sidx=%d requester='%s'\n", peer_ip, peer_port, done.filename, done.sentence_index, done.requester);
                
                if (!sentence_lock_owned_by(done.filename, done.sentence_index, client_socket)) {
                    int cur_idx = sentence_lock_find_for_owner(done.filename, client_socket);
                    if (cur_idx < 0) { send_error_to(client_socket, 409, "Not lock owner"); continue; }
                    sentence_lock_release(done.filename, cur_idx);
                } else {
                    sentence_lock_release(done.filename, done.sentence_index);
                }
                
                MsgHeader rh = { .command = CMD_ACK, .payload_size = 0 };
                LOG_SS("[CLIENT %s:%d] WRITE_DONE ACK for '%s'\n", peer_ip, peer_port, done.filename);
                send_all(client_socket, &rh, sizeof(rh));
                continue;
            }
            case CMD_STREAM: {
                if (h.payload_size != (int)sizeof(MsgStreamRequest)) {
                    send_error_to(client_socket, 400, "Bad payload size");
                    size_t rem = h.payload_size; char drain[512];
                    while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(client_socket, drain, chunk)) break; rem -= chunk; }
                    close(client_socket);
                    sentence_lock_release_all_for_owner(client_socket);
                    return NULL;
                }
                MsgStreamRequest rq;
                if (!recv_all(client_socket, &rq, sizeof(rq))) break;
                
                LOG_SS("[CLIENT %s:%d] STREAM request filename='%s' requester='%s'\n", peer_ip, peer_port, rq.filename, rq.requester);
                if (!is_valid_filename(rq.filename)) { send_error_to(client_socket, 400, "Invalid filename"); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; }
                
                if (!ss_check_read_access(rq.filename, rq.requester)) {
                    send_error_to(client_socket, 403, "Unauthorized");
                    close(client_socket);
                    sentence_lock_release_all_for_owner(client_socket);
                    return NULL;
                }
                
                char path[512]; snprintf(path, sizeof(path), STORAGE_ROOT "/%s", rq.filename);
                struct stat st;
                if (stat(path, &st) != 0 || !S_ISREG(st.st_mode)) { send_error_to(client_socket, 404, "Not found"); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; }
                FILE* f = fopen(path, "rb"); if (!f) { send_error_to(client_socket, 404, "Not found"); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; }
                
                MsgHeader ack = { .command = CMD_ACK, .payload_size = (int)st.st_size };
                LOG_SS("[CLIENT %s:%d] STREAM start '%s' size=%lld\n", peer_ip, peer_port, rq.filename, (long long)st.st_size);
                if (!send_all(client_socket, &ack, sizeof(ack))) { fclose(f); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; }
                
                int c; int in_word = 0; char word[4096]; size_t wpos = 0;
                while ((c = fgetc(f)) != EOF) {
                    int is_ws = (c==' '||c=='\n'||c=='\t'||c=='\r'||c=='\f'||c=='\v');
                    if (!is_ws) {
                        if (wpos + 1 < sizeof(word)) { word[wpos++] = (char)c; }
                        in_word = 1;
                    } else {
                        if (in_word) {
                            if (wpos > 0) { if (!send_all(client_socket, word, wpos)) { fclose(f); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; } }
                            char ws[4096]; size_t wss = 0; ws[wss++] = (char)c;
                            int c2;
                            while ((c2 = fgetc(f)) != EOF) {
                                if (c2==' '||c2=='\n'||c2=='\t'||c2=='\r'||c2=='\f'||c2=='\v') {
                                    if (wss + 1 < sizeof(ws)) ws[wss++] = (char)c2;
                                } else {
                                    ungetc(c2, f);
                                    break;
                                }
                            }
                            if (wss > 0) { if (!send_all(client_socket, ws, wss)) { fclose(f); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; } }
                            usleep(100000);
                            wpos = 0; in_word = 0;
                        } else {
                            char ch = (char)c; if (!send_all(client_socket, &ch, 1)) { fclose(f); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; }
                        }
                    }
                }
                if (in_word && wpos > 0) {
                    if (!send_all(client_socket, word, wpos)) { fclose(f); close(client_socket); sentence_lock_release_all_for_owner(client_socket); return NULL; }
                    usleep(100000);
                }
                fclose(f);
                LOG_SS("[CLIENT %s:%d] STREAM end '%s'\n", peer_ip, peer_port, rq.filename);
                
                // Record access time
                {
                    char meta_path[512]; snprintf(meta_path, sizeof(meta_path), STORAGE_ROOT "/%s.meta", rq.filename);
                    FILE* mf_acc = fopen(meta_path, "a");
                    if (mf_acc) { time_t now = time(NULL); fprintf(mf_acc, "accessed:%lld\n", (long long)now); fclose(mf_acc); }
                }
                
                close(client_socket);
                sentence_lock_release_all_for_owner(client_socket);
                return NULL;
            }
            default: {
                size_t rem = h.payload_size; char drain[512];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(client_socket, drain, chunk)) break; rem -= chunk; }
                send_error_to(client_socket, 400, "Unknown command");
                continue;
            }
        }
    }

    close(client_socket);
    sentence_lock_release_all_for_owner(client_socket);
    return NULL;
}

void* handle_client_connections(void* arg) {
    int client_listen_port = *(int*)arg;
    int server_fd;
    struct sockaddr_in address;
    int opt = 1;

    if ((server_fd = socket(AF_INET, SOCK_STREAM, 0)) == 0) {
        LOGE_SS("Client socket creation failed: %s\n", strerror(errno));
        return NULL;
    }
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))) {
        LOGE_SS("setsockopt failed: %s\n", strerror(errno));
        return NULL;
    }
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(client_listen_port);

    if (bind(server_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        LOGE_SS("Client socket bind failed: %s\n", strerror(errno));
        return NULL;
    }
    if (listen(server_fd, 5) < 0) {
        LOGE_SS("Client socket listen failed: %s\n", strerror(errno));
        return NULL;
    }

    LOG_SS("Storage Server now listening for CLIENTS on port %d...\n", client_listen_port);

    while (true) {
        int client_socket;
        struct sockaddr_in caddr; socklen_t clen = sizeof(caddr);
        if ((client_socket = accept(server_fd, (struct sockaddr*)&caddr, &clen)) < 0) {
            LOGE_SS("Client accept failed: %s\n", strerror(errno));
            continue;
        }
        char ipbuf[INET_ADDRSTRLEN] = {0}; inet_ntop(AF_INET, &caddr.sin_addr, ipbuf, sizeof(ipbuf));
        int cport = (int)ntohs(caddr.sin_port);
        LOG_SS("Received a direct client connection from %s:%d (fd=%d)\n", ipbuf, cport, client_socket);

        pthread_t tid;
        ClientSessionArgs* a = (ClientSessionArgs*)malloc(sizeof(ClientSessionArgs));
        if (!a) { close(client_socket); continue; }
        a->client_socket = client_socket;
        strncpy(a->client_ip, ipbuf, sizeof(a->client_ip)-1); a->client_ip[sizeof(a->client_ip)-1] = '\0';
        a->client_port = cport;
        if (pthread_create(&tid, NULL, handle_one_client, a) != 0) {
            LOGE_SS("pthread_create (client session) failed: %s\n", strerror(errno));
            close(client_socket);
            free(a);
            continue;
        }
        pthread_detach(tid);
    }
    return NULL;
}
