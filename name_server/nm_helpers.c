#include "nm_helpers.h"
#include "../common/common.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>
#include <arpa/inet.h>

void nm_send_error(int socket, int code, const char* msg) {
    MsgHeader h = {0};
    MsgError e = {0};
    h.command = CMD_ERROR;
    h.payload_size = sizeof(MsgError);
    e.code = code;
    strncpy(e.message, msg ? msg : "error", sizeof(e.message)-1);
    LOGE_NM("Sending ERROR to socket %d (%d): %s\n", socket, code, e.message);
    send_all(socket, &h, sizeof(h));
    send_all(socket, &e, sizeof(e));
}

void nm_send_ack(int socket) {
    MsgHeader h = { .command = CMD_ACK, .payload_size = 0 };
    send_all(socket, &h, sizeof(h));
}

int nm_fetch_file_from_ss(const char* ss_ip, int ss_port, const char* filename, const char* requester, char** out_data, int* out_size) {
    if (!ss_ip || !filename || !requester || !out_data || !out_size) return -1;
    *out_data = NULL; *out_size = 0;
    
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -2;
    
    struct sockaddr_in addr; 
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET; 
    addr.sin_port = htons((uint16_t)ss_port);
    if (inet_pton(AF_INET, ss_ip, &addr.sin_addr) <= 0) { close(fd); return -3; }
    if (connect(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) { close(fd); return -4; }
    
    MsgHeader rq = { .command = CMD_READ_FILE, .payload_size = sizeof(MsgReadFile) };
    MsgReadFile rf = {0}; 
    strncpy(rf.filename, filename, MAX_FILENAME_LEN-1); 
    strncpy(rf.requester, requester, MAX_USERNAME_LEN-1);
    
    if (!send_all(fd, &rq, sizeof(rq)) || !send_all(fd, &rf, sizeof(rf))) { close(fd); return -5; }
    
    MsgHeader rs; 
    if (!recv_all(fd, &rs, sizeof(rs))) { close(fd); return -6; }
    
    if (rs.command == CMD_ERROR && rs.payload_size == sizeof(MsgError)) {
        MsgError e; 
        (void)recv_all(fd, &e, sizeof(e)); 
        close(fd); 
        return -1000 - e.code; 
    }
    
    if (rs.command != CMD_ACK || rs.payload_size < 0) {
        int rem = rs.payload_size; 
        char drain[512]; 
        while (rem > 0) { 
            int ch = rem > (int)sizeof(drain) ? (int)sizeof(drain) : rem; 
            ssize_t r = recv(fd, drain, (size_t)ch, 0); 
            if (r <= 0) break; 
            rem -= (int)r; 
        }
        close(fd); 
        return -7;
    }
    
    int n = rs.payload_size;
    char* buf = (char*)malloc((size_t)n + 1);
    if (!buf) {
        int rem = n; 
        char drain[512]; 
        while (rem > 0) { 
            int ch = rem > (int)sizeof(drain) ? (int)sizeof(drain) : rem; 
            ssize_t r = recv(fd, drain, (size_t)ch, 0); 
            if (r <= 0) break; 
            rem -= (int)r; 
        }
        close(fd); 
        return -8;
    }
    
    if (n > 0 && !recv_all(fd, buf, (size_t)n)) { 
        free(buf); 
        close(fd); 
        return -9; 
    }
    
    buf[n] = '\0';
    *out_data = buf; 
    *out_size = n;
    
    close(fd);
    return 0;
}
