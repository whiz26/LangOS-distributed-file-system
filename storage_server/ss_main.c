#include "ss_client_handler.h"
#include "ss_nm_handler.h"
#include "ss_locks.h"
#include "ss_helpers.h"
#include "../common/common.h"
#include "../protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <sys/stat.h>
#include <dirent.h>
#include <signal.h>

#ifndef STORAGE_ROOT
#define STORAGE_ROOT "ss_data"
#endif

int main(int argc, char const *argv[]) {
    // Avoid termination on broken pipe when NM disconnects
    signal(SIGPIPE, SIG_IGN);

    if (argc < 2) {
        LOGE_SS("Usage: %s <client_listen_port> [nm_ip_address]\n", argv[0]);
        return 1;
    }

    int client_listen_port = atoi(argv[1]);
    if (client_listen_port <= 0 || client_listen_port > 65535) {
        LOGE_SS("Invalid port number.\n");
        return 1;
    }

    // Parse Name Server IP (default to localhost)
    const char* nm_ip = (argc >= 3) ? argv[2] : "127.0.0.1";

    init_sentence_locks();

    // --- Start Thread to Listen for Clients ---
    pthread_t client_thread_id;
    // We malloc the port to pass to the thread so its scope outlives this block (or just pass value since main won't exit)
    int* port_arg = malloc(sizeof(int));
    *port_arg = client_listen_port;
    if (pthread_create(&client_thread_id, NULL, handle_client_connections, port_arg) != 0) {
        perror("[SS] Failed to create client listener thread");
        return 1;
    }

    // --- Connect to Name Server ---
    struct sockaddr_in nm_address;
    int nm_socket;
    if ((nm_socket = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("[SS] Socket creation error");
        return 1;
    }

    nm_address.sin_family = AF_INET;
    nm_address.sin_port = htons(NAME_SERVER_PORT);

    if (inet_pton(AF_INET, nm_ip, &nm_address.sin_addr) <= 0) {
        perror("[SS] Invalid address/ Address not supported");
        return 1;
    }

    LOG_SS("Connecting to Name Server at %s:%d...\n", nm_ip, NAME_SERVER_PORT);

    if (connect(nm_socket, (struct sockaddr *)&nm_address, sizeof(nm_address)) < 0) {
        perror("[SS] Connection Failed");
        return 1;
    }

    LOG_SS("Connected to Name Server!\n");

    // Ensure storage root exists
    if (ensure_dir(STORAGE_ROOT) != 0) {
        LOGE_SS("Failed to ensure storage root '%s'\n", STORAGE_ROOT);
        return 1;
    }

    // --- Register with Name Server ---
    MsgHeader header;
    MsgRegisterSS reg_msg;

    memset(&reg_msg, 0, sizeof(reg_msg));
    header.command = CMD_REGISTER_SS;
    header.payload_size = sizeof(MsgRegisterSS);
    reg_msg.client_listen_port = client_listen_port;

    // Build initial file list (newline-separated) as a best-effort snapshot
    DIR* d = opendir(STORAGE_ROOT);
    if (d) {
        struct dirent* de;
        size_t used = 0;
        while ((de = readdir(d)) != NULL) {
            const char* name = de->d_name;
            if (!name || name[0] == '.') continue; // skip . and .. and hidden
            const char* dot = strrchr(name, '.');
            if (dot && strcmp(dot, ".meta") == 0) continue;
            
            char pbuf[512];
            snprintf(pbuf, sizeof(pbuf), STORAGE_ROOT "/%s", name);
            struct stat st;
            if (stat(pbuf, &st) != 0 || !S_ISREG(st.st_mode)) continue;

            size_t len = strlen(name);
            if (len + 1 > sizeof(reg_msg.initial_files) - used - 1) break;
            memcpy(reg_msg.initial_files + used, name, len);
            used += len;
            reg_msg.initial_files[used++] = '\n';
            reg_msg.initial_files[used] = '\0';
        }
        closedir(d);
    }

    LOG_SS("Registering with NM (Client Port: %d, %sinitial file list sent)...\n",
           client_listen_port,
           reg_msg.initial_files[0] ? "" : "no ");

    if (!send_all(nm_socket, &header, sizeof(MsgHeader))) return 1;
    if (!send_all(nm_socket, &reg_msg, sizeof(MsgRegisterSS))) return 1;

    if (!recv_all(nm_socket, &header, sizeof(MsgHeader))) {
        LOGE_SS("Failed to receive ACK from NM.\n");
        return 1;
    }

    if (header.command == CMD_ACK) {
        LOG_SS("Registration successful!\n");
    } else {
        LOGE_SS("Registration failed (Received command %d).\n", header.command);
        return 1;
    }
    
    // --- Start Thread to Listen for NM Commands ---
    pthread_t nm_thread_id;
    int* nm_sock_arg = malloc(sizeof(int));
    *nm_sock_arg = nm_socket;
    if(pthread_create(&nm_thread_id, NULL, listen_to_nm, nm_sock_arg) != 0) {
        perror("[SS] Failed to create NM listener thread");
        return 1;
    }

    pthread_join(client_thread_id, NULL);
    pthread_join(nm_thread_id, NULL);
    
    close(nm_socket);
    return 0;
}
