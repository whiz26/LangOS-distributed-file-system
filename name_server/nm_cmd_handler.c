#include "nm_cmd_handler.h"
#include "nm_cmd_client.h"
#include "nm_connection.h"
#include "nm_registry.h"
#include "nm_helpers.h"
#include "nm_users.h"
#include "../common/common.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

void handle_register_ss(int slot, const MsgRegisterSS* msg) {
    nm_connections_lock();
    nm_connection_get(slot)->type = CONN_TYPE_SS;
    nm_connection_get(slot)->client_port = msg->client_listen_port;
    pthread_mutex_init(&nm_connection_get(slot)->ss_io_mutex, NULL);
    nm_connections_unlock();

    LOG_NM("Storage Server registered from %s. Listening for clients on port %d. (Slot: %d)\n",
        nm_connection_get(slot)->ip_addr, msg->client_listen_port, slot);

    // If SS supplied an initial file list, seed the registry now
    if (msg->initial_files[0] != '\0') {
        LOG_NM("Seeding registry from SS slot %d initial file list.\n", slot);
        const char* p = msg->initial_files;
        char line[MAX_FILENAME_LEN];
        while (*p) {
            size_t k = 0;
            // read until newline or buffer full
            while (*p && *p != '\n' && k + 1 < sizeof(line)) {
                line[k++] = *p++;
            }
            if (*p == '\n') p++;
            line[k] = '\0';
            if (k > 0) {
                registry_add_file_if_absent(line, "", slot);
            }
        }
    }

    send_ack(nm_connection_get(slot)->socket);

    // Still perform a full refresh to pick up metadata and any races
    registry_refresh_from_ss();
}

void handle_register_client(int slot, const MsgRegisterClient* msg) {
    nm_connections_lock();
    nm_connection_get(slot)->type = CONN_TYPE_CLIENT;

    // Ensure username is null-terminated
    strncpy(nm_connection_get(slot)->username, msg->username, MAX_USERNAME_LEN - 1);
    nm_connection_get(slot)->username[MAX_USERNAME_LEN - 1] = '\0';

    // If the client supplied an IP, prefer that over the socket-derived one
    if (msg->client_ip[0] != '\0') {
        strncpy(nm_connection_get(slot)->ip_addr, msg->client_ip, INET_ADDRSTRLEN - 1);
        nm_connection_get(slot)->ip_addr[INET_ADDRSTRLEN - 1] = '\0';
    }
    nm_connections_unlock();

    // Add user to historical list if not already present
    pthread_mutex_lock(&historical_users_mutex);
    int found = 0;
    for (int i = 0; i < historical_user_count; i++) {
        if (strcmp(historical_users[i], msg->username) == 0) {
            found = 1;
            break;
        }
    }
    if (!found && historical_user_count < MAX_HISTORICAL_USERS) {
        strncpy(historical_users[historical_user_count], msg->username, MAX_USERNAME_LEN - 1);
        historical_users[historical_user_count][MAX_USERNAME_LEN - 1] = '\0';
        historical_user_count++;
        LOG_NM("Added '%s' to historical users list (total: %d)\n", msg->username, historical_user_count);
    }
    pthread_mutex_unlock(&historical_users_mutex);

    LOG_NM("Client '%s' registered (ip=%s, nm_port=%d, ss_port=%d, slot=%d)\n",
        nm_connection_get(slot)->username,
        nm_connection_get(slot)->ip_addr,
        msg->nm_port,
        msg->ss_port,
        slot);

    send_ack(nm_connection_get(slot)->socket);
}

void* handle_connection(void* arg) {
    ThreadArgs* args = (ThreadArgs*)arg;
    int socket = args->socket;
    char ip[INET_ADDRSTRLEN];
    strcpy(ip, args->ip_addr);
    free(args); // We've copied the args, so free the heap memory

    // Find a free slot in the connections array
    int slot = -1;
    nm_connections_lock();
    for (int i = 0; i < MAX_CONNECTIONS; i++) {
        if (nm_connection_get(i)->type == CONN_TYPE_FREE) {
            slot = i;
            nm_connection_get(i)->type = -1; // Mark as "in progress"
            nm_connection_get(i)->socket = socket;
            strcpy(nm_connection_get(i)->ip_addr, ip);
            break;
        }
    }
    nm_connections_unlock();

    if (slot == -1) {
        LOGE_NM("Max connections reached. Rejecting %s.\n", ip);
        // TODO: Send CMD_ERROR (Server Busy)
        close(socket);
        return NULL;
    }

    MsgHeader header;
    // Read the first header to see who this is
    if (!recv_all(socket, &header, sizeof(MsgHeader))) {
        LOGE_NM("Failed to read header from %s. Disconnecting.\n", ip);
        close(socket);
        // Free the slot
        nm_connections_lock();
        nm_connection_get(slot)->type = CONN_TYPE_FREE;
        nm_connection_get(slot)->socket = -1;
        nm_connections_unlock();
        return NULL;
    }

    // Route based on the command
    bool registration_successful = true;
    switch (header.command) {
        case CMD_REGISTER_SS: {
            MsgRegisterSS msg;
            if (!recv_all(socket, &msg, sizeof(MsgRegisterSS))) {
                LOGE_NM("Failed to read REG_SS payload from %s.\n", ip);
                registration_successful = false;
            } else {
                handle_register_ss(slot, &msg);
            }
            break;
        }
        case CMD_REGISTER_CLIENT: {
            MsgRegisterClient msg;
            if (!recv_all(socket, &msg, sizeof(MsgRegisterClient))) {
                LOGE_NM("Failed to read REG_CLIENT payload from %s.\n", ip);
                registration_successful = false;
            } else {
                handle_register_client(slot, &msg);
            }
            break;
        }
        default:
            LOGE_NM("Unknown command %d from %s.\n", header.command, ip);
            registration_successful = false;
            break;
    }
    
    if (!registration_successful) {
        // Free the slot
        nm_connections_lock();
        nm_connection_get(slot)->type = CONN_TYPE_FREE;
        nm_connection_get(slot)->socket = -1;
        nm_connections_unlock();
        close(socket);
        return NULL;
    }
    
    // --- MAIN COMMAND LOOP for this connection ---
    LOG_NM("Connection from %s (Socket %d, Slot %d) registered. Now in idle loop.\n", ip, socket, slot);

    // IMPORTANT: Do not read from SS sockets here, or you'll steal replies
    // that client threads are synchronously waiting to proxy.
    if (nm_connection_get(slot)->type == CONN_TYPE_SS) {
        // Park this thread; keep the socket open for client threads to use.
        while (true) {
            sleep(3600);
        }
    }

    while (recv_all(socket, &header, sizeof(MsgHeader))) {
        LOG_NM("Received command %d from socket %d (Slot %d, type=%d user='%s' ip=%s)\n", header.command, socket, slot, nm_connection_get(slot)->type, nm_connection_get(slot)->username, nm_connection_get(slot)->ip_addr);

        // Handle selected commands here
        if (header.command == CMD_CREATE_FILE && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgCreateFile)) {
                send_error(socket, 400, "Bad payload size");
                continue;
            }
            MsgCreateFile payload;
            if (!recv_all(socket, &payload, sizeof(payload))) {
                send_error(socket, 400, "Failed to read payload");
                continue;
            }
            LOG_NM("CREATE request filename='%s' owner='%s' from user='%s' ip=%s slot=%d\n", payload.filename, payload.owner, nm_connection_get(slot)->username, nm_connection_get(slot)->ip_addr, slot);

            // Attempt to forward to a live SS; if the first one fails, prune it and retry once.
            int attempts = 0;
            while (attempts < 2) {
                int ss_slot = choose_ss_slot();
                if (ss_slot < 0) {
                    LOGE_NM("No Storage Server available for CREATE '%s'\n", payload.filename);
                    send_error(socket, 503, "No Storage Server available");
                    break;
                }

                // Forward to SS with per-SS serialization
                int ss_sock;
                nm_connections_lock();
                ss_sock = nm_connection_get(ss_slot)->socket;
                char ss_ip_local[INET_ADDRSTRLEN];
                int ss_cport_local = nm_connection_get(ss_slot)->client_port;
                strncpy(ss_ip_local, nm_connection_get(ss_slot)->ip_addr, sizeof(ss_ip_local)-1);
                ss_ip_local[sizeof(ss_ip_local)-1] = '\0';
                nm_connections_unlock();
                LOG_NM("Forwarding CREATE '%s' (owner=%s) to SS at %s:%d (Slot %d)\n",
                       payload.filename, payload.owner, ss_ip_local, ss_cport_local, ss_slot);

                pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
                MsgHeader ss_resp;
                int ok = 1;
                do {
                    MsgHeader fwd = (MsgHeader){0};
                    fwd.command = CMD_CREATE_FILE;
                    fwd.payload_size = sizeof(MsgCreateFile);
                    if (!send_all(ss_sock, &fwd, sizeof(fwd)) ||
                        !send_all(ss_sock, &payload, sizeof(payload))) {
                        ok = 0; break;
                    }
                    if (!recv_all(ss_sock, &ss_resp, sizeof(ss_resp))) { ok = 0; break; }
                    LOG_NM("CREATE SS response cmd=%d payload=%d (file='%s')\n", ss_resp.command, ss_resp.payload_size, payload.filename);
                    if (ss_resp.command == CMD_ACK) {
                        registry_add_file_if_absent(payload.filename, payload.owner, ss_slot);
                    }
                    if (!send_all(socket, &ss_resp, sizeof(ss_resp))) { /* client disconnected */ }
                    size_t remaining = ss_resp.payload_size; char buf[4096];
                    while (remaining > 0) {
                        size_t chunk = remaining > sizeof(buf) ? sizeof(buf) : remaining;
                        if (!recv_all(ss_sock, buf, chunk)) { ok = 0; break; }
                        if (!send_all(socket, buf, chunk)) { break; }
                        remaining -= chunk;
                    }
                } while (0);
                pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);

                if (ok) {
                    // Refresh NM cache for this file so subsequent INFO/VIEW are up-to-date
                    registry_update_one_from_ss(ss_slot, payload.filename);
                    break; // success
                }

                // Mark failed SS as dead and retry once with a different SS
                LOGE_NM("SS slot %d failed during CREATE; pruning and retrying...\n", ss_slot);
                nm_connections_lock();
                int oldfd = nm_connection_get(ss_slot)->socket;
                nm_connection_get(ss_slot)->type = CONN_TYPE_FREE;
                nm_connection_get(ss_slot)->socket = -1;
                nm_connections_unlock();
                if (oldfd >= 0) close(oldfd);

                attempts++;
                if (attempts >= 2) {
                    send_error(socket, 502, "Failed to contact Storage Server");
                }
            }
            continue;
        } else if (header.command == CMD_VIEW_FILES && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            // Serve from cache; only refresh if user asked for all files and cache is empty

            // Validate payload
            if (header.payload_size != sizeof(MsgViewFilesRequest)) {
                size_t rem = header.payload_size; char drain[512];
                while (rem > 0) { size_t chunk = rem > sizeof(drain)?sizeof(drain):rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
                send_error(socket, 400, "Bad payload size");
                continue;
            }
            MsgViewFilesRequest vreq = {0};
            if (!recv_all(socket, &vreq, sizeof(vreq))) { send_error(socket, 400, "Payload read failed"); continue; }
            LOG_NM("VIEW request from user='%s' ip=%s flags: show_all=%d long_list=%d\n", nm_connection_get(slot)->username, nm_connection_get(slot)->ip_addr, vreq.show_all, vreq.long_list);

            // Always refresh registry from all connected SS to handle topology changes
            // This ensures VIEW is consistent even when Storage Servers switch
            registry_refresh_from_ss();

            // Use authenticated requester; honor flags:
            // - show_all=0: list only files requester can access (owner/readers/writers)
            // - show_all=1: list all files in the system
            char requester[MAX_USERNAME_LEN] = {0};
            strncpy(requester, nm_connection_get(slot)->username, MAX_USERNAME_LEN-1);

            char buffer[16384]; buffer[0] = '\0'; size_t pos = 0, cap = sizeof(buffer);

            // Don't preemptively refresh metadata for VIEW without -a flag
            // Instead, fetch owner info on-demand only for files that pass initial checks
            // This avoids expensive N*RTT overhead when there are many files

            // For long_list (-l flag), only refresh if cache is stale or empty
            // Changed from: always refresh all files on every -l request
            // Now: rely on cached metadata; refresh only on explicit cache miss
            if (vreq.long_list) {
                int need_refresh = 0;
                pthread_mutex_lock(&file_registry_mutex);
                for (int i = 0; i < file_count; i++) {
                    if (file_registry[i].size_bytes == 0 && file_registry[i].owner[0] == '\0') {
                        need_refresh = 1;
                        break;
                    }
                }
                pthread_mutex_unlock(&file_registry_mutex);
                if (need_refresh) {
                    registry_refresh_from_ss();
                }
            }

            pthread_mutex_lock(&file_registry_mutex);
            for (int i = 0; i < file_count; i++) {
                const char* fname = file_registry[i].filename;
                const char* owner = file_registry[i].owner;
                const char* readers = file_registry[i].readers;
                const char* writers = file_registry[i].writers;
                char linebuf[2048] = {0};

                int include_file = 1;
                if (!vreq.show_all) {
                    // Lazy metadata fetch: only query SS if we don't have owner info yet
                    if (owner[0] == '\0') {
                        int ss_slot = file_registry[i].ss_slot;
                        pthread_mutex_unlock(&file_registry_mutex);
                        registry_update_one_from_ss(ss_slot, fname);
                        pthread_mutex_lock(&file_registry_mutex);
                        // Re-read potentially updated values
                        owner = file_registry[i].owner;
                        readers = file_registry[i].readers;
                        writers = file_registry[i].writers;
                    }
                    
                    include_file = 0;
                    if (owner[0] && strncmp(owner, requester, MAX_USERNAME_LEN)==0) include_file = 1;
                    else if (nm_list_contains(readers, requester)) include_file = 1;
                    else if (nm_list_contains(writers, requester)) include_file = 1;
                }
                if (!include_file) continue;

                if (vreq.long_list) {
                    // Build compact one-line from cached fields
                    char last[128] = "", lastmod[128] = "";
                    time_t ac = (time_t)file_registry[i].last_access;
                    time_t mo = (time_t)file_registry[i].last_modified;
                    struct tm tmv;
                    if (file_registry[i].last_access && localtime_r(&ac, &tmv)) strftime(last, sizeof(last), "%Y-%m-%d %H:%M:%S", &tmv);
                    if (file_registry[i].last_modified && localtime_r(&mo, &tmv)) strftime(lastmod, sizeof(lastmod), "%Y-%m-%d %H:%M:%S", &tmv);
                    snprintf(linebuf, sizeof(linebuf), "%s\towner:%s\tsize:%lld\twords:%lld\tchars:%lld\tlast_access:%s (%lld)\tlast_modified:%s (%lld)\n",
                             fname,
                             owner[0]?owner:"",
                             file_registry[i].size_bytes,
                             file_registry[i].words_cnt,
                             file_registry[i].chars_cnt,
                             last[0]?last:"",
                             file_registry[i].last_access,
                             lastmod[0]?lastmod:"",
                             file_registry[i].last_modified);
                } else {
                    snprintf(linebuf, sizeof(linebuf), "%s\n", fname);
                }

                size_t ln = strlen(linebuf);
                if (pos + ln >= cap) break;
                memcpy(buffer + pos, linebuf, ln); pos += ln; buffer[pos] = '\0';
            }
            pthread_mutex_unlock(&file_registry_mutex);

            MsgViewFilesResponse resp = {0};
            strncpy(resp.file_list, buffer, sizeof(resp.file_list)-1);
            MsgHeader h = { .command = CMD_VIEW_FILES_RESP, .payload_size = sizeof(resp) };
            LOG_NM("VIEW response bytes=%zu to user='%s'\n", sizeof(resp), nm_connection_get(slot)->username);
            send_all(socket, &h, sizeof(h));
            send_all(socket, &resp, sizeof(resp));
            continue;
        } else if (header.command == CMD_READ_FILE && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgReadFile)) {
                send_error(socket, 400, "Bad payload size");
                // Drain unexpected payload if any
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
                continue;
            }
            MsgReadFile req;
            if (!recv_all(socket, &req, sizeof(req))) {
                send_error(socket, 400, "Payload read failed");
                continue;
            }
            LOG_NM("READ routing request filename='%s' requester='%s' from ip=%s\n", req.filename, req.requester, nm_connection_get(slot)->ip_addr);

            // Try cache-first; refresh only on miss

            MsgReadFileResponse resp = {0};
            resp.found = 0;

            int idx = file_index_find(req.filename);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx >= 0) {
                int ss_slot = file_registry[idx].ss_slot;
                nm_connections_lock();
                if (ss_slot >= 0 && ss_slot < MAX_CONNECTIONS &&
                    nm_connection_get(ss_slot)->type == CONN_TYPE_SS && nm_connection_get(ss_slot)->socket >= 0 &&
                    is_ss_alive_nblk(nm_connection_get(ss_slot)->socket)) {
                    resp.found = 1;
                    strncpy(resp.ss_ip, nm_connection_get(ss_slot)->ip_addr, MAX_IP_LEN - 1);
                    resp.ss_port = nm_connection_get(ss_slot)->client_port;
                } else if (ss_slot >= 0 && ss_slot < MAX_CONNECTIONS && nm_connection_get(ss_slot)->type == CONN_TYPE_SS) {
                    // prune dead SS
                    LOG_NM("Pruning dead SS slot %d referenced by file '%s'\n", ss_slot, req.filename);
                    int oldfd = nm_connection_get(ss_slot)->socket;
                    nm_connection_get(ss_slot)->type = CONN_TYPE_FREE;
                    nm_connection_get(ss_slot)->socket = -1;
                    nm_connections_unlock();
                    if (oldfd >= 0) close(oldfd);
                    nm_connections_lock();
                }
                nm_connections_unlock();
            }
            pthread_mutex_unlock(&file_registry_mutex);

            if (!resp.found) {
                registry_refresh_from_ss();
                idx = file_index_find(req.filename);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx >= 0) {
                    int ss_slot = file_registry[idx].ss_slot;
                    nm_connections_lock();
                    if (ss_slot >= 0 && ss_slot < MAX_CONNECTIONS &&
                        nm_connection_get(ss_slot)->type == CONN_TYPE_SS && nm_connection_get(ss_slot)->socket >= 0 &&
                        is_ss_alive_nblk(nm_connection_get(ss_slot)->socket)) {
                        resp.found = 1;
                        strncpy(resp.ss_ip, nm_connection_get(ss_slot)->ip_addr, MAX_IP_LEN - 1);
                        resp.ss_port = nm_connection_get(ss_slot)->client_port;
                    } else if (ss_slot >= 0 && ss_slot < MAX_CONNECTIONS && nm_connection_get(ss_slot)->type == CONN_TYPE_SS) {
                        int oldfd = nm_connection_get(ss_slot)->socket;
                        nm_connection_get(ss_slot)->type = CONN_TYPE_FREE;
                        nm_connection_get(ss_slot)->socket = -1;
                        nm_connections_unlock();
                        if (oldfd >= 0) close(oldfd);
                        nm_connections_lock();
                    }
                    nm_connections_unlock();
                }
                pthread_mutex_unlock(&file_registry_mutex);
            }

            MsgHeader h = {0};
            h.command = CMD_READ_FILE_RESP;
            h.payload_size = sizeof(resp);
            LOG_NM("READ routing response filename='%s' found=%d ss=%s:%d to user='%s'\n", req.filename, resp.found, resp.ss_ip, resp.ss_port, nm_connection_get(slot)->username);
            send_all(socket, &h, sizeof(h));
            send_all(socket, &resp, sizeof(resp));
            continue;
        } else if ((header.command == CMD_ADD_ACCESS || header.command == CMD_REM_ACCESS) && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgAccessChange)) {
                send_error(socket, 400, "Bad payload size");
                // Drain unexpected payload
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
                continue;
            }
            MsgAccessChange req;
            if (!recv_all(socket, &req, sizeof(req))) {
                send_error(socket, 400, "Payload read failed");
                continue;
            }
            LOG_NM("%s request file='%s' target='%s' by user='%s'\n", (header.command==CMD_ADD_ACCESS?"ADD_ACCESS":"REM_ACCESS"), req.filename, req.target, nm_connection_get(slot)->username);
            // Validate that target user exists (per spec Q&A). Only enforced for ADDACCESS.
            if (header.command == CMD_ADD_ACCESS) {
                if (!is_user_registered(req.target)) {
                    send_error(socket, 404, "Target user not registered");
                    continue;
                }
            }
            // Find owning SS (cache-first; refresh on miss)
            int ss_slot = -1;
            int idx_acc = file_index_find(req.filename);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx_acc >= 0) ss_slot = file_registry[idx_acc].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (ss_slot < 0) {
                registry_refresh_from_ss();
                idx_acc = file_index_find(req.filename);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx_acc >= 0) ss_slot = file_registry[idx_acc].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (ss_slot < 0) {
                send_error(socket, 404, "File not found");
                continue;
            }

            // Overwrite requester with authenticated client username
            nm_connections_lock();
            strncpy(req.requester, nm_connection_get(slot)->username, MAX_USERNAME_LEN - 1);
            req.requester[MAX_USERNAME_LEN - 1] = '\0';
            int ss_sock_local = nm_connection_get(ss_slot)->socket;
            nm_connections_unlock();

            // Forward to SS and proxy response with serialization
            pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
            MsgHeader rs;
            do {
                MsgHeader fwd = {0};
                fwd.command = header.command;
                fwd.payload_size = sizeof(req);
                if (!send_all(ss_sock_local, &fwd, sizeof(fwd)) || !send_all(ss_sock_local, &req, sizeof(req))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "Failed to contact Storage Server");
                    continue;
                }
                if (!recv_all(ss_sock_local, &rs, sizeof(rs))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "No response from Storage Server");
                    continue;
                }
                LOG_NM("Proxied %s response cmd=%d payload=%d for file='%s' to user='%s'\n", (header.command==CMD_ADD_ACCESS?"ADD_ACCESS":"REM_ACCESS"), rs.command, rs.payload_size, req.filename, nm_connection_get(slot)->username);
                if (!send_all(socket, &rs, sizeof(rs))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    continue;
                }
                // Proxy any payload while holding SS lock
                size_t rem = rs.payload_size; char buf[512];
                while (rem > 0) {
                    size_t chunk = rem > sizeof(buf) ? sizeof(buf) : rem;
                    if (!recv_all(ss_sock_local, buf, chunk)) break;
                    if (!send_all(socket, buf, chunk)) break;
                    rem -= chunk;
                }
            } while (0);
            pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
            // If ACL change succeeded, refresh cached INFO for this file
            if (rs.command == CMD_ACK) {
                registry_update_one_from_ss(ss_slot, req.filename);
            }
            continue;
        } else if (header.command == CMD_INFO && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgInfoRequest)) {
                send_error(socket, 400, "Bad payload size");
                // Drain
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
                continue;
            }
            MsgInfoRequest req;
            if (!recv_all(socket, &req, sizeof(req))) {
                send_error(socket, 400, "Payload read failed");
                continue;
            }
            LOG_NM("INFO request filename='%s' from user='%s' ip=%s\n", req.filename, nm_connection_get(slot)->username, nm_connection_get(slot)->ip_addr);

            // Authenticated requester
            char requester[MAX_USERNAME_LEN] = {0};
            strncpy(requester, nm_connection_get(slot)->username, MAX_USERNAME_LEN-1);

            // Ensure registry has mapping; refresh if empty or filename not yet present
            int idx = file_index_find(req.filename);
            int ss_slot = -1;
            pthread_mutex_lock(&file_registry_mutex);
            if (idx >= 0) ss_slot = file_registry[idx].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (idx < 0) {
                // Try global refresh to discover file location
                registry_refresh_from_ss();
                idx = file_index_find(req.filename);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx >= 0) ss_slot = file_registry[idx].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (idx < 0) { send_error(socket, 404, "File not found"); continue; }

            // If ACL fields or info cache look empty, refresh this one file from its SS
            int need_single_refresh = 0;
            pthread_mutex_lock(&file_registry_mutex);
            if (file_registry[idx].info_str[0] == '\0' || file_registry[idx].owner[0] == '\0') need_single_refresh = 1;
            pthread_mutex_unlock(&file_registry_mutex);
            if (need_single_refresh && ss_slot >= 0) {
                registry_update_one_from_ss(ss_slot, req.filename);
            }

            // Check ACL: owner, reader, or writer only
            int allowed = 0;
            char owner[MAX_USERNAME_LEN] = {0};
            char readers[1024] = {0};
            char writers[1024] = {0};
            pthread_mutex_lock(&file_registry_mutex);
            if (idx >= 0 && idx < file_count) {
                strncpy(owner, file_registry[idx].owner, sizeof(owner)-1);
                strncpy(readers, file_registry[idx].readers, sizeof(readers)-1);
                strncpy(writers, file_registry[idx].writers, sizeof(writers)-1);
            }
            pthread_mutex_unlock(&file_registry_mutex);
            if ((owner[0] && strncmp(owner, requester, MAX_USERNAME_LEN)==0) || nm_list_contains(readers, requester) || nm_list_contains(writers, requester)) {
                allowed = 1;
            }
            if (!allowed) {
                LOG_NM("INFO '%s' denied for user %s\n", req.filename, requester);
                send_error(socket, 403, "Forbidden");
                continue;
            }

            // Always refresh this file's INFO from its owning SS so stats are up-to-date
            if (ss_slot >= 0) {
                registry_update_one_from_ss(ss_slot, req.filename);
            }

            // Serve INFO from NM cache after refresh
            MsgInfoResponse resp = {0};
            pthread_mutex_lock(&file_registry_mutex);
            if (idx >= 0 && idx < file_count) {
                if (file_registry[idx].info_str[0]) {
                    strncpy(resp.info, file_registry[idx].info_str, sizeof(resp.info)-1);
                } else {
                    // Fallback: synthesize minimal info if string missing
                    snprintf(resp.info, sizeof(resp.info),
                             "filename: %s\nowner: %s\nsize: %lld\nwords: %lld\nchars: %lld\n",
                             file_registry[idx].filename,
                             file_registry[idx].owner,
                             file_registry[idx].size_bytes,
                             file_registry[idx].words_cnt,
                             file_registry[idx].chars_cnt);
                }
            }
            pthread_mutex_unlock(&file_registry_mutex);

        MsgHeader h = { .command = CMD_INFO_RESP, .payload_size = sizeof(resp) };
        LOG_NM("INFO response for '%s' bytes=%zu to user='%s'\n", req.filename, sizeof(resp), nm_connection_get(slot)->username);
            send_all(socket, &h, sizeof(h));
            send_all(socket, &resp, sizeof(resp));
            continue;
    } else if (header.command == CMD_UNDO && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgUndoRequest)) {
                send_error(socket, 400, "Bad payload size");
                // Drain unexpected payload
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
                continue;
            }
            MsgUndoRequest req;
            if (!recv_all(socket, &req, sizeof(req))) { send_error(socket, 400, "Payload read failed"); continue; }
            LOG_NM("UNDO request filename='%s' by user='%s' ip=%s\n", req.filename, nm_connection_get(slot)->username, nm_connection_get(slot)->ip_addr);
            // Overwrite requester with authenticated username
            strncpy(req.requester, nm_connection_get(slot)->username, MAX_USERNAME_LEN-1);
            req.requester[MAX_USERNAME_LEN-1] = '\0';

            // Find owning SS (cache-first; refresh on miss)
            int ss_slot = -1;
            int idx_undo = file_index_find(req.filename);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx_undo >= 0) ss_slot = file_registry[idx_undo].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (ss_slot < 0) {
                registry_refresh_from_ss();
                idx_undo = file_index_find(req.filename);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx_undo >= 0) ss_slot = file_registry[idx_undo].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (ss_slot < 0) { send_error(socket, 404, "File not found"); continue; }

            nm_connections_lock();
            int ss_sock_local = nm_connection_get(ss_slot)->socket;
            nm_connections_unlock();

            pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
            MsgHeader rs;
            do {
                MsgHeader fwd = {0}; fwd.command = CMD_UNDO; fwd.payload_size = sizeof(req);
                if (!send_all(ss_sock_local, &fwd, sizeof(fwd)) || !send_all(ss_sock_local, &req, sizeof(req))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "Failed to contact Storage Server");
                    continue;
                }
                if (!recv_all(ss_sock_local, &rs, sizeof(rs))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "No response from Storage Server");
                    continue;
                }
                LOG_NM("Proxied UNDO response cmd=%d payload=%d for '%s'\n", rs.command, rs.payload_size, req.filename);
                if (!send_all(socket, &rs, sizeof(rs))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    continue;
                }
                size_t rem = rs.payload_size; char buf[512];
                while (rem > 0) {
                    size_t chunk = rem > sizeof(buf) ? sizeof(buf) : rem;
                    if (!recv_all(ss_sock_local, buf, chunk)) break;
                    if (!send_all(socket, buf, chunk)) break;
                    rem -= chunk;
                }
            } while (0);
            pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
            continue;
        } else if ((header.command == CMD_TRASH_LIST || header.command == CMD_TRASH_RECOVER || header.command == CMD_TRASH_EMPTY) && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            // Handle Trash Bin operations
            if ((header.command == CMD_TRASH_LIST   && header.payload_size != (int)sizeof(MsgTrashList)) ||
                (header.command == CMD_TRASH_RECOVER&& header.payload_size != (int)sizeof(MsgTrashRecover)) ||
                (header.command == CMD_TRASH_EMPTY  && header.payload_size != (int)sizeof(MsgTrashEmpty))) {
                size_t rem = header.payload_size; char drain[256]; while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, ch)) break; rem -= ch; }
                send_error(socket, 400, "Bad payload size");
                continue;
            }
            MsgTrashList tl; MsgTrashRecover tr; MsgTrashEmpty te;
            if (header.command == CMD_TRASH_LIST) { if (!recv_all(socket, &tl, sizeof(tl))) { send_error(socket, 400, "Payload read failed"); continue; } }
            else if (header.command == CMD_TRASH_RECOVER) { if (!recv_all(socket, &tr, sizeof(tr))) { send_error(socket, 400, "Payload read failed"); continue; } }
            else { if (!recv_all(socket, &te, sizeof(te))) { send_error(socket, 400, "Payload read failed"); continue; } }

            // Overwrite owner with authenticated username to enforce access
            nm_connections_lock();
            const char* auth_user = nm_connection_get(slot)->username;
            nm_connections_unlock();
            if (header.command == CMD_TRASH_LIST) { strncpy(tl.owner, auth_user, MAX_USERNAME_LEN-1); }
            else if (header.command == CMD_TRASH_RECOVER) { strncpy(tr.owner, auth_user, MAX_USERNAME_LEN-1); }
            else { strncpy(te.owner, auth_user, MAX_USERNAME_LEN-1); }

            if (header.command == CMD_TRASH_LIST) {
                LOG_NM("TRASH LIST request by user='%s'\n", auth_user);
                // Query all SS and aggregate lists
                MsgTrashListResp agg = {0}; size_t pos = 0, cap = sizeof(agg.files);
                nm_connections_lock();
                for (int i = 0; i < MAX_CONNECTIONS; i++) {
                    if (nm_connection_get(i)->type != CONN_TYPE_SS || nm_connection_get(i)->socket < 0) continue;
                    int ss_sock = nm_connection_get(i)->socket;
                    nm_connections_unlock(); // release while holding per-SS lock
                    pthread_mutex_lock(&nm_connection_get(i)->ss_io_mutex);
                    MsgHeader fwd = { .command = CMD_TRASH_LIST, .payload_size = sizeof(tl) };
                    if (!send_all(ss_sock, &fwd, sizeof(fwd)) || !send_all(ss_sock, &tl, sizeof(tl))) {
                        pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex);
                        nm_connections_lock();
                        continue; // skip this SS
                    }
                    MsgHeader rs; if (!recv_all(ss_sock, &rs, sizeof(rs))) { pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); continue; }
                    if (rs.command == CMD_TRASH_LIST_RESP && rs.payload_size == (int)sizeof(MsgTrashListResp)) {
                        MsgTrashListResp part = {0}; if (recv_all(ss_sock, &part, sizeof(part))) {
                            size_t len = strnlen(part.files, sizeof(part.files));
                            if (len > 0) {
                                if (pos + len >= cap) len = cap - pos - 1;
                                if (len > 0) { memcpy(agg.files + pos, part.files, len); pos += len; agg.files[pos] = '\0'; }
                            }
                        }
                    } else {
                        // Drain
                        size_t rem = rs.payload_size; char drain[256]; while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(ss_sock, drain, ch)) break; rem -= ch; }
                    }
                    pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex);
                    nm_connections_lock();
                }
                nm_connections_unlock();
                MsgHeader h = { .command = CMD_TRASH_LIST_RESP, .payload_size = sizeof(agg) };
                LOG_NM("TRASH LIST RESP bytes=%zu to user='%s'\n", sizeof(agg), nm_connection_get(slot)->username);
                send_all(socket, &h, sizeof(h));
                send_all(socket, &agg, sizeof(agg));
                continue;
            }

            if (header.command == CMD_TRASH_RECOVER) {
                int recovered = 0; int recovered_ss = -1;
                nm_connections_lock();
                for (int i = 0; i < MAX_CONNECTIONS; i++) {
                    if (nm_connection_get(i)->type != CONN_TYPE_SS || nm_connection_get(i)->socket < 0) continue;
                    int ss_sock = nm_connection_get(i)->socket;
                    nm_connections_unlock();
                    pthread_mutex_lock(&nm_connection_get(i)->ss_io_mutex);
                    MsgHeader fwd = { .command = CMD_TRASH_RECOVER, .payload_size = sizeof(tr) };
                    if (!send_all(ss_sock, &fwd, sizeof(fwd)) || !send_all(ss_sock, &tr, sizeof(tr))) {
                        pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex);
                        nm_connections_lock();
                        continue;
                    }
                    MsgHeader rs; if (!recv_all(ss_sock, &rs, sizeof(rs))) { pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); continue; }
                    if (rs.command == CMD_ACK) {
                        recovered = 1; recovered_ss = i; pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); break;
                    } else {
                        // Drain payload and try next
                        size_t rem = rs.payload_size; char drain[256]; while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(ss_sock, drain, ch)) break; rem -= ch; }
                    }
                    pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex);
                    nm_connections_lock();
                }
                nm_connections_unlock();
                if (!recovered) { LOGE_NM("TRASH RECOVER not found owner='%s' file='%s'\n", tr.owner, tr.filename); send_error(socket, 404, "Not found in trash"); continue; }
                // Update registry: add mapping and refresh INFO
                const char* newname = (tr.newname[0] ? tr.newname : tr.filename);
                registry_add_file_if_absent(newname, tr.owner, recovered_ss);
                registry_update_one_from_ss(recovered_ss, newname);
                LOG_NM("TRASH RECOVER ACK '%s' as '%s' owner='%s'\n", tr.filename, newname, tr.owner);
                send_ack(socket);
                continue;
            }

            if (header.command == CMD_TRASH_EMPTY) {
                int ok_all = 1; int any_acted = 0;
                if (te.all) {
                    // Broadcast to all SS
                    nm_connections_lock();
                    for (int i = 0; i < MAX_CONNECTIONS; i++) {
                        if (nm_connection_get(i)->type != CONN_TYPE_SS || nm_connection_get(i)->socket < 0) continue;
                        int ss_sock = nm_connection_get(i)->socket;
                        nm_connections_unlock();
                        pthread_mutex_lock(&nm_connection_get(i)->ss_io_mutex);
                        MsgHeader fwd = { .command = CMD_TRASH_EMPTY, .payload_size = sizeof(te) };
                        if (!send_all(ss_sock, &fwd, sizeof(fwd)) || !send_all(ss_sock, &te, sizeof(te))) {
                            ok_all = 0; pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); continue;
                        }
                        MsgHeader rs; if (!recv_all(ss_sock, &rs, sizeof(rs))) { ok_all = 0; pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); continue; }
                        if (rs.command == CMD_ACK) { any_acted = 1; }
                        else { ok_all = 0; }
                        // Drain payload if any
                        size_t rem = rs.payload_size; char drain[256]; while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(ss_sock, drain, ch)) break; rem -= ch; }
                        pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex);
                        nm_connections_lock();
                    }
                    nm_connections_unlock();
                    if (!any_acted) { LOGE_NM("EMPTYTRASH all: nothing to remove for user '%s'\n", nm_connection_get(slot)->username); send_error(socket, 404, "Nothing to remove"); continue; }
                    if (!ok_all) { send_error(socket, 500, "Some items could not be removed"); continue; }
                    LOG_NM("EMPTYTRASH all ACK for user '%s'\n", nm_connection_get(slot)->username); send_ack(socket); continue;
                } else {
                    // Remove a specific file from trash: try all SS until one ACKs
                    nm_connections_lock();
                    for (int i = 0; i < MAX_CONNECTIONS; i++) {
                        if (nm_connection_get(i)->type != CONN_TYPE_SS || nm_connection_get(i)->socket < 0) continue;
                        int ss_sock = nm_connection_get(i)->socket;
                        nm_connections_unlock();
                        pthread_mutex_lock(&nm_connection_get(i)->ss_io_mutex);
                        MsgHeader fwd = { .command = CMD_TRASH_EMPTY, .payload_size = sizeof(te) };
                        if (!send_all(ss_sock, &fwd, sizeof(fwd)) || !send_all(ss_sock, &te, sizeof(te))) {
                            pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); continue;
                        }
                        MsgHeader rs; if (!recv_all(ss_sock, &rs, sizeof(rs))) { pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); continue; }
                        if (rs.command == CMD_ACK) { any_acted = 1; pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex); nm_connections_lock(); break; }
                        // Drain and try next
                        size_t rem = rs.payload_size; char drain[256]; while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(ss_sock, drain, ch)) break; rem -= ch; }
                        pthread_mutex_unlock(&nm_connection_get(i)->ss_io_mutex);
                        nm_connections_lock();
                    }
                    nm_connections_unlock();
                    if (!any_acted) { LOGE_NM("EMPTYTRASH single not found owner='%s' file='%s'\n", te.owner, te.filename); send_error(socket, 404, "Not found in trash"); continue; }
                    LOG_NM("EMPTYTRASH ACK owner='%s' file='%s'\n", te.owner, te.filename); send_ack(socket); continue;
                }
            }
        } else if ((header.command == CMD_CHECKPOINT_CREATE || header.command == CMD_CHECKPOINT_VIEW || header.command == CMD_CHECKPOINT_REVERT || header.command == CMD_CHECKPOINT_LIST) && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            // Validate payload sizes by type and read into a union-like buffer
            if ((header.command == CMD_CHECKPOINT_CREATE && header.payload_size != (int)sizeof(MsgCheckpointCreate)) ||
                (header.command == CMD_CHECKPOINT_VIEW   && header.payload_size != (int)sizeof(MsgCheckpointView))   ||
                (header.command == CMD_CHECKPOINT_REVERT && header.payload_size != (int)sizeof(MsgCheckpointRevert)) ||
                (header.command == CMD_CHECKPOINT_LIST   && header.payload_size != (int)sizeof(MsgCheckpointList))) {
                // Drain
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
                send_error(socket, 400, "Bad payload size");
                continue;
            }
            // Read payload
            MsgCheckpointCreate ccreate; MsgCheckpointView cview; MsgCheckpointRevert crevert; MsgCheckpointList clist;
            const char* fname = NULL;
            if (header.command == CMD_CHECKPOINT_CREATE) { if (!recv_all(socket, &ccreate, sizeof(ccreate))) { send_error(socket, 400, "Payload read failed"); continue; } fname = ccreate.filename; LOG_NM("CHECKPOINT CREATE file='%s' tag='%s' by '%s'\n", ccreate.filename, ccreate.tag, nm_connection_get(slot)->username); }
            else if (header.command == CMD_CHECKPOINT_VIEW) { if (!recv_all(socket, &cview, sizeof(cview))) { send_error(socket, 400, "Payload read failed"); continue; } fname = cview.filename; LOG_NM("CHECKPOINT VIEW file='%s' tag='%s' by '%s'\n", cview.filename, cview.tag, nm_connection_get(slot)->username); }
            else if (header.command == CMD_CHECKPOINT_REVERT) { if (!recv_all(socket, &crevert, sizeof(crevert))) { send_error(socket, 400, "Payload read failed"); continue; } fname = crevert.filename; LOG_NM("CHECKPOINT REVERT file='%s' tag='%s' by '%s'\n", crevert.filename, crevert.tag, nm_connection_get(slot)->username); }
            else { if (!recv_all(socket, &clist, sizeof(clist))) { send_error(socket, 400, "Payload read failed"); continue; } fname = clist.filename; LOG_NM("CHECKPOINT LIST file='%s' by '%s'\n", clist.filename, nm_connection_get(slot)->username); }

            // Resolve owning SS (cache-first; refresh on miss)
            int ss_slot = -1;
            int idx_cp = file_index_find(fname);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx_cp >= 0) ss_slot = file_registry[idx_cp].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (ss_slot < 0) {
                registry_refresh_from_ss();
                idx_cp = file_index_find(fname);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx_cp >= 0) ss_slot = file_registry[idx_cp].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (ss_slot < 0) { send_error(socket, 404, "File not found"); continue; }

            // Overwrite requester with authenticated username
            nm_connections_lock();
            const char* auth_user = nm_connection_get(slot)->username;
            nm_connections_unlock();
            if (header.command == CMD_CHECKPOINT_CREATE) { strncpy(ccreate.requester, auth_user, MAX_USERNAME_LEN-1); }
            else if (header.command == CMD_CHECKPOINT_VIEW) { strncpy(cview.requester, auth_user, MAX_USERNAME_LEN-1); }
            else if (header.command == CMD_CHECKPOINT_REVERT) { strncpy(crevert.requester, auth_user, MAX_USERNAME_LEN-1); }
            else { strncpy(clist.requester, auth_user, MAX_USERNAME_LEN-1); }

            // Forward to SS with serialization; proxy response (including variable payload like VIEW)
            pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
            MsgHeader rs;
            do {
                int ss_sock_local;
                nm_connections_lock();
                ss_sock_local = nm_connection_get(ss_slot)->socket;
                nm_connections_unlock();

                MsgHeader fwd = { .command = header.command, .payload_size = header.payload_size };
                if (!send_all(ss_sock_local, &fwd, sizeof(fwd))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                // Send payload
                if (header.command == CMD_CHECKPOINT_CREATE) {
                    if (!send_all(ss_sock_local, &ccreate, sizeof(ccreate))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                } else if (header.command == CMD_CHECKPOINT_VIEW) {
                    if (!send_all(ss_sock_local, &cview, sizeof(cview))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                } else if (header.command == CMD_CHECKPOINT_REVERT) {
                    if (!send_all(ss_sock_local, &crevert, sizeof(crevert))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                } else {
                    if (!send_all(ss_sock_local, &clist, sizeof(clist))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                }

                if (!recv_all(ss_sock_local, &rs, sizeof(rs))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "No response from Storage Server");
                    continue;
                }
                LOG_NM("Proxied CHECKPOINT cmd=%d payload=%d for file='%s'\n", rs.command, rs.payload_size, fname);
                if (!send_all(socket, &rs, sizeof(rs))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); continue; }
                size_t rem = rs.payload_size; char buf[4096];
                while (rem > 0) {
                    size_t chunk = rem > sizeof(buf) ? sizeof(buf) : rem;
                    if (!recv_all(ss_sock_local, buf, chunk)) break;
                    if (!send_all(socket, buf, chunk)) break;
                    rem -= chunk;
                }
                // If revert succeeded, refresh cached INFO for this file
                if (header.command == CMD_CHECKPOINT_REVERT && rs.command == CMD_ACK) {
                    registry_update_one_from_ss(ss_slot, fname);
                }
            } while (0);
            pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
            continue;
        } else if ((header.command == CMD_REQUEST_ACCESS || header.command == CMD_LIST_REQUESTS || header.command == CMD_RESPOND_REQUEST) && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            // Validate and read payload by type
            if ((header.command == CMD_REQUEST_ACCESS   && header.payload_size != (int)sizeof(MsgAccessRequestCreate)) ||
                (header.command == CMD_LIST_REQUESTS    && header.payload_size != (int)sizeof(MsgAccessRequestList))   ||
                (header.command == CMD_RESPOND_REQUEST  && header.payload_size != (int)sizeof(MsgAccessRequestRespond))) {
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, ch)) break; rem -= ch; }
                send_error(socket, 400, "Bad payload size");
                continue;
            }
            // Read payloads
            MsgAccessRequestCreate creq; MsgAccessRequestList lreq; MsgAccessRequestRespond rreq;
            const char* fname = NULL;
            if (header.command == CMD_REQUEST_ACCESS) { if (!recv_all(socket, &creq, sizeof(creq))) { send_error(socket, 400, "Payload read failed"); continue; } fname = creq.filename; LOG_NM("REQUEST_ACCESS file='%s' want_write=%d by '%s'\n", creq.filename, creq.want_write, nm_connection_get(slot)->username); }
            else if (header.command == CMD_LIST_REQUESTS) { if (!recv_all(socket, &lreq, sizeof(lreq))) { send_error(socket, 400, "Payload read failed"); continue; } fname = lreq.filename; LOG_NM("LIST_REQUESTS file='%s' by '%s'\n", lreq.filename, nm_connection_get(slot)->username); }
            else { if (!recv_all(socket, &rreq, sizeof(rreq))) { send_error(socket, 400, "Payload read failed"); continue; } fname = rreq.filename; LOG_NM("RESPOND_REQUEST file='%s' target='%s' approve=%d write=%d by '%s'\n", rreq.filename, rreq.target, rreq.approve, rreq.grant_write, nm_connection_get(slot)->username); }

            // Resolve owning SS (cache-first; refresh on miss)
            int ss_slot = -1;
            int idx_ar = file_index_find(fname);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx_ar >= 0) ss_slot = file_registry[idx_ar].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (ss_slot < 0) {
                registry_refresh_from_ss();
                idx_ar = file_index_find(fname);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx_ar >= 0) ss_slot = file_registry[idx_ar].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (ss_slot < 0) { send_error(socket, 404, "File not found"); continue; }

            // Overwrite requester with authenticated username
            const char* auth = nm_connection_get(slot)->username;
            if (header.command == CMD_REQUEST_ACCESS) { strncpy(creq.requester, auth, MAX_USERNAME_LEN-1); }
            else if (header.command == CMD_LIST_REQUESTS) { strncpy(lreq.requester, auth, MAX_USERNAME_LEN-1); }
            else { strncpy(rreq.requester, auth, MAX_USERNAME_LEN-1); }

            // Forward to SS with serialization and proxy response
            pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
            MsgHeader rs;
            do {
                int ss_sock_local;
                nm_connections_lock();
                ss_sock_local = nm_connection_get(ss_slot)->socket;
                nm_connections_unlock();

                MsgHeader fwd = { .command = header.command, .payload_size = header.payload_size };
                if (!send_all(ss_sock_local, &fwd, sizeof(fwd))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                if (header.command == CMD_REQUEST_ACCESS) {
                    if (!send_all(ss_sock_local, &creq, sizeof(creq))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                } else if (header.command == CMD_LIST_REQUESTS) {
                    if (!send_all(ss_sock_local, &lreq, sizeof(lreq))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                } else {
                    if (!send_all(ss_sock_local, &rreq, sizeof(rreq))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to contact Storage Server"); continue; }
                }

                if (!recv_all(ss_sock_local, &rs, sizeof(rs))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "No response from Storage Server"); continue; }
                LOG_NM("Proxied %s response cmd=%d payload=%d file='%s'\n", (header.command==CMD_REQUEST_ACCESS?"REQUEST_ACCESS":(header.command==CMD_LIST_REQUESTS?"LIST_REQUESTS":"RESPOND_REQUEST")), rs.command, rs.payload_size, fname);
                if (!send_all(socket, &rs, sizeof(rs))) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); continue; }
                size_t rem = rs.payload_size; char buf[4096];
                while (rem > 0) { size_t ch = rem > sizeof(buf) ? sizeof(buf) : rem; if (!recv_all(ss_sock_local, buf, ch)) break; if (!send_all(socket, buf, ch)) break; rem -= ch; }
                // If approval succeeded, refresh cached INFO (ACL changed)
                if (header.command == CMD_RESPOND_REQUEST && rs.command == CMD_ACK && rreq.approve) {
                    registry_update_one_from_ss(ss_slot, fname);
                }
            } while (0);
            pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
            continue;
    } else if (header.command == CMD_LIST_USERS && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            // No payload expected; if present, drain it
            if (header.payload_size > 0) {
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
            }

            // Assemble list of ALL registered users (historical + current)
            MsgUsersListResponse resp = {0};
            size_t pos = 0, cap = sizeof(resp.users);
            pthread_mutex_lock(&historical_users_mutex);
            for (int i = 0; i < historical_user_count; i++) {
                const char* u = historical_users[i];
                size_t ulen = strnlen(u, MAX_USERNAME_LEN);
                if (ulen > 0 && ulen + 1 <= cap - pos) {
                    memcpy(resp.users + pos, u, ulen); 
                    pos += ulen; 
                    resp.users[pos++] = '\n';
                } else if (ulen + 1 > cap - pos) {
                    break; // buffer full
                }
            }
            pthread_mutex_unlock(&historical_users_mutex);

            MsgHeader h = { .command = CMD_LIST_USERS_RESP, .payload_size = sizeof(resp) };
            LOG_NM("LIST users response (total registered: %d) bytes=%zu to user='%s'\n", historical_user_count, sizeof(resp), nm_connection_get(slot)->username);
            send_all(socket, &h, sizeof(h));
            send_all(socket, &resp, sizeof(resp));
            continue;
        } else if (header.command == CMD_EXEC && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgExecRequest)) {
                send_error(socket, 400, "Bad payload size");
                // Drain
                size_t rem = header.payload_size; char drain[256];
                while (rem > 0) { size_t chunk = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(socket, drain, chunk)) break; rem -= chunk; }
                continue;
            }
            MsgExecRequest rq;
            if (!recv_all(socket, &rq, sizeof(rq))) { send_error(socket, 400, "Payload read failed"); continue; }
            LOG_NM("EXEC request filename='%s' from user='%s'\n", rq.filename, nm_connection_get(slot)->username);
            // Overwrite requester with authenticated username
            strncpy(rq.requester, nm_connection_get(slot)->username, MAX_USERNAME_LEN-1);
            rq.requester[MAX_USERNAME_LEN-1] = '\0';

            // Resolve owning SS (cache-first; refresh on miss)
            int ss_slot = -1;
            int idx_exec = file_index_find(rq.filename);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx_exec >= 0) ss_slot = file_registry[idx_exec].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (ss_slot < 0) {
                registry_refresh_from_ss();
                idx_exec = file_index_find(rq.filename);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx_exec >= 0) ss_slot = file_registry[idx_exec].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (ss_slot < 0) { send_error(socket, 404, "File not found"); continue; }

            // Fetch file content over NM↔SS channel (serialized) using CMD_READ_FILE
            char* file_data = NULL; int file_size = 0; int fetch_err = 0;
            pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
            do {
                int ss_sock_local;
                nm_connections_lock();
                ss_sock_local = nm_connection_get(ss_slot)->socket;
                nm_connections_unlock();
                MsgHeader fwd = { .command = CMD_READ_FILE, .payload_size = sizeof(MsgReadFile) };
                MsgReadFile rf = {0}; strncpy(rf.filename, rq.filename, MAX_FILENAME_LEN-1); strncpy(rf.requester, rq.requester, MAX_USERNAME_LEN-1);
                if (!send_all(ss_sock_local, &fwd, sizeof(fwd)) || !send_all(ss_sock_local, &rf, sizeof(rf))) { fetch_err = 502; break; }
                MsgHeader rs; if (!recv_all(ss_sock_local, &rs, sizeof(rs))) { fetch_err = 502; break; }
                if (rs.command == CMD_ERROR && rs.payload_size == sizeof(MsgError)) {
                    MsgError e; if (!recv_all(ss_sock_local, &e, sizeof(e))) { fetch_err = 502; } else { fetch_err = e.code ? e.code : 502; }
                    break;
                }
                if (rs.command != CMD_ACK || rs.payload_size < 0) {
                    // drain any payload
                    size_t rem = rs.payload_size; char drain[512]; while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(ss_sock_local, drain, ch)) break; rem -= ch; }
                    fetch_err = 502; break;
                }
                int n = rs.payload_size;
                file_data = (char*)malloc((size_t)n + 1);
                if (!file_data) { // drain
                    size_t rem = n; char drain[512]; while (rem > 0) { size_t ch = rem > sizeof(drain) ? sizeof(drain) : rem; if (!recv_all(ss_sock_local, drain, ch)) break; rem -= ch; }
                    fetch_err = 500; break;
                }
                if (n > 0 && !recv_all(ss_sock_local, file_data, (size_t)n)) { free(file_data); file_data = NULL; fetch_err = 502; break; }
                file_data[n] = '\0'; file_size = n;
            } while (0);
            pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
            if (fetch_err) { if (file_data) free(file_data); send_error(socket, fetch_err, "READ denied or failed"); continue; }
            LOG_NM("EXEC fetched file '%s' size=%d via NM-SS channel (slot %d)\n", rq.filename, file_size, ss_slot);

            // Execute on Name Server host using /bin/sh -s < tmpfile, capturing stdout+stderr
            char tmpl[] = "/tmp/nm_exec_XXXXXX";
            int tfd = mkstemp(tmpl);
            if (tfd < 0) {
                free(file_data);
                send_error(socket, 500, "mkstemp failed");
                continue;
            }
            ssize_t wr = 0; ssize_t to_write = file_size; char* p = file_data;
            while (to_write > 0) { ssize_t n = write(tfd, p, (size_t)to_write > 8192 ? 8192 : (size_t)to_write); if (n <= 0) break; to_write -= n; p += n; wr += n; }
            close(tfd);

            char cmd[512]; snprintf(cmd, sizeof(cmd), "/bin/sh -s < %s 2>&1", tmpl);
            FILE* pp = popen(cmd, "r");
            if (!pp) {
                unlink(tmpl);
                free(file_data);
                send_error(socket, 500, "popen failed");
                continue;
            }
            // Keep the temp file until the shell finishes; unlink after pclose to avoid races
            free(file_data);

            // Read all output
            char* out = NULL; size_t out_sz = 0; size_t out_cap = 0;
            char obuf[4096]; size_t r;
            while ((r = fread(obuf, 1, sizeof(obuf), pp)) > 0) {
                if (out_sz + r + 1 > out_cap) { size_t new_cap = out_cap ? out_cap * 2 : 8192; while (new_cap < out_sz + r + 1) new_cap *= 2; char* nbuf = realloc(out, new_cap); if (!nbuf) { out_sz = 0; break; } out = nbuf; out_cap = new_cap; }
                memcpy(out + out_sz, obuf, r); out_sz += r; out[out_sz] = '\0';
            }
            pclose(pp);
            unlink(tmpl);

            // Send output as ACK payload (if no output, send zero-length ACK)
            if (!out) {
                MsgHeader ah0 = { .command = CMD_ACK, .payload_size = 0 };
                LOG_NM("EXEC ACK no output for '%s' to user '%s'\n", rq.filename, nm_connection_get(slot)->username);
                send_all(socket, &ah0, sizeof(ah0));
                continue;
            }
            MsgHeader ah = { .command = CMD_ACK, .payload_size = (int)out_sz };
            LOG_NM("EXEC ACK output bytes=%zu for '%s' to user '%s'\n", out_sz, rq.filename, nm_connection_get(slot)->username);
            if (!send_all(socket, &ah, sizeof(ah)) || (out_sz > 0 && !send_all(socket, out, out_sz))) {
                // client disconnected; drop
            }
            free(out);
            continue;
        }

    if (header.command == CMD_DELETE_FILE && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgDeleteFile)) {
                send_error(socket, 400, "Bad payload size");
                continue;
            }
            MsgDeleteFile payload;
            if (!recv_all(socket, &payload, sizeof(payload))) {
                send_error(socket, 400, "Failed to read payload");
                continue;
            }
            LOG_NM("DELETE request filename='%s' by user='%s' ip=%s\n", payload.filename, nm_connection_get(slot)->username, nm_connection_get(slot)->ip_addr);

            // Overwrite requester with authenticated username
            strncpy(payload.requester, nm_connection_get(slot)->username, MAX_USERNAME_LEN-1);
            payload.requester[MAX_USERNAME_LEN-1] = '\0';

            // Resolve owning SS for this file (cache-first; refresh on miss)
            int ss_slot = -1;
            int idx_del = file_index_find(payload.filename);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx_del >= 0) ss_slot = file_registry[idx_del].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (ss_slot < 0) {
                registry_refresh_from_ss();
                idx_del = file_index_find(payload.filename);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx_del >= 0) ss_slot = file_registry[idx_del].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (ss_slot < 0) {
                send_error(socket, 404, "File not found");
                continue;
            }

            // Forward to SS with per-SS serialization
            nm_connections_lock();
            int ss_sock_local = nm_connection_get(ss_slot)->socket;
            nm_connections_unlock();
         LOG_NM("Forwarding DELETE '%s' to SS at %s:%d (Slot %d)\n",
             payload.filename, nm_connection_get(ss_slot)->ip_addr, nm_connection_get(ss_slot)->client_port, ss_slot);

            MsgHeader ss_resp;
            pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
            do {
                MsgHeader fwd = {0};
                fwd.command = CMD_DELETE_FILE;
                fwd.payload_size = sizeof(MsgDeleteFile);
                if (!send_all(ss_sock_local, &fwd, sizeof(fwd)) ||
                    !send_all(ss_sock_local, &payload, sizeof(payload))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "Failed to contact Storage Server");
                    continue;
                }

                // Receive SS response and proxy it back to the client
                if (!recv_all(ss_sock_local, &ss_resp, sizeof(ss_resp))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "No response from Storage Server");
                    continue;
                }
                LOG_NM("DELETE SS response cmd=%d payload=%d for '%s'\n", ss_resp.command, ss_resp.payload_size, payload.filename);
                // Send header to client now
                if (!send_all(socket, &ss_resp, sizeof(ss_resp))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    continue;
                }

                // Forward payload in full (if any) while holding lock
                size_t remaining = ss_resp.payload_size;
                char buf[4096];
                while (remaining > 0) {
                    size_t chunk = remaining > sizeof(buf) ? sizeof(buf) : remaining;
                    if (!recv_all(ss_sock_local, buf, chunk)) {
                        pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                        send_error(socket, 502, "Failed to read SS payload");
                        break;
                    }
                    if (!send_all(socket, buf, chunk)) {
                        break;
                    }
                    remaining -= chunk;
                }
            } while (0);
            pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
            // Optionally, remove from registry on success
            if (ss_resp.command == CMD_ACK) {
                pthread_mutex_lock(&file_registry_mutex);
                for (int i = 0; i < file_count; i++) {
                    if (strncmp(file_registry[i].filename, payload.filename, MAX_FILENAME_LEN) == 0) {
                        // compact array
                        for (int j = i + 1; j < file_count; j++) file_registry[j-1] = file_registry[j];
                        file_count--;
                        break;
                    }
                }
                pthread_mutex_unlock(&file_registry_mutex);
                // Rebuild fast index after mutation
                file_index_build();
            }
            continue;
        }

        if (header.command == CMD_CLEAR_FILE && nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
            if (header.payload_size != sizeof(MsgClearFile)) {
                send_error(socket, 400, "Bad payload size");
                continue;
            }
            MsgClearFile payload;
            if (!recv_all(socket, &payload, sizeof(payload))) {
                send_error(socket, 400, "Failed to read payload");
                continue;
            }
            LOG_NM("CLEAR request filename='%s' by user='%s'\n", payload.filename, nm_connection_get(slot)->username);

            // Overwrite requester with authenticated username
            strncpy(payload.requester, nm_connection_get(slot)->username, MAX_USERNAME_LEN-1);
            payload.requester[MAX_USERNAME_LEN-1] = '\0';

            // Resolve owning SS for this file (cache-first; refresh on miss)
            int ss_slot = -1;
            int idx_clr = file_index_find(payload.filename);
            pthread_mutex_lock(&file_registry_mutex);
            if (idx_clr >= 0) ss_slot = file_registry[idx_clr].ss_slot;
            pthread_mutex_unlock(&file_registry_mutex);
            if (ss_slot < 0) {
                registry_refresh_from_ss();
                idx_clr = file_index_find(payload.filename);
                pthread_mutex_lock(&file_registry_mutex);
                if (idx_clr >= 0) ss_slot = file_registry[idx_clr].ss_slot;
                pthread_mutex_unlock(&file_registry_mutex);
            }
            if (ss_slot < 0) {
                send_error(socket, 404, "File not found");
                continue;
            }

            // Forward to SS with per-SS serialization
            nm_connections_lock();
            int ss_sock_local = nm_connection_get(ss_slot)->socket;
            nm_connections_unlock();
            LOG_NM("Forwarding CLEAR '%s' to SS at %s:%d (Slot %d)\n",
                   payload.filename, nm_connection_get(ss_slot)->ip_addr, nm_connection_get(ss_slot)->client_port, ss_slot);

            MsgHeader ss_resp;
            pthread_mutex_lock(&nm_connection_get(ss_slot)->ss_io_mutex);
            do {
                MsgHeader fwd = {0};
                fwd.command = CMD_CLEAR_FILE;
                fwd.payload_size = sizeof(MsgClearFile);
                if (!send_all(ss_sock_local, &fwd, sizeof(fwd)) ||
                    !send_all(ss_sock_local, &payload, sizeof(payload))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "Failed to contact Storage Server");
                    continue;
                }

                if (!recv_all(ss_sock_local, &ss_resp, sizeof(ss_resp))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    send_error(socket, 502, "No response from Storage Server");
                    continue;
                }
                LOG_NM("CLEAR SS response cmd=%d payload=%d for '%s'\n", ss_resp.command, ss_resp.payload_size, payload.filename);
                // Relay header
                if (!send_all(socket, &ss_resp, sizeof(ss_resp))) {
                    pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
                    continue;
                }

                // Drain/relay payload if any
                size_t remaining = ss_resp.payload_size; char buf[4096];
                while (remaining > 0) {
                    size_t chunk = remaining > sizeof(buf) ? sizeof(buf) : remaining;
                    if (!recv_all(ss_sock_local, buf, chunk)) { pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex); send_error(socket, 502, "Failed to read SS payload"); break; }
                    if (!send_all(socket, buf, chunk)) { break; }
                    remaining -= chunk;
                }
            } while (0);
            pthread_mutex_unlock(&nm_connection_get(ss_slot)->ss_io_mutex);
            continue;
        }

        // TODO: handle other client commands...
    }
    
    // If recv_all fails, the client disconnected
    LOG_NM("Connection from %s (Socket %d, Slot %d) disconnected.\n", ip, socket, slot);
    
    // --- CLEANUP ---
    // Free the slot
    nm_connections_lock();
    if (nm_connection_get(slot)->type == CONN_TYPE_SS) {
    LOG_NM("Removed Storage Server (Slot %d) from active list.\n", slot);
        // Destroy per-SS mutex
        pthread_mutex_destroy(&nm_connection_get(slot)->ss_io_mutex);
    } else if (nm_connection_get(slot)->type == CONN_TYPE_CLIENT) {
    LOG_NM("Removed Client '%s' (Slot %d) from active list.\n", nm_connection_get(slot)->username, slot);
    }
    nm_connection_get(slot)->type = CONN_TYPE_FREE;
    nm_connection_get(slot)->socket = -1;
    nm_connections_unlock();

    close(socket);
    return NULL;
}

