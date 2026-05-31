#ifndef NETWORK_UTILS_H
#define NETWORK_UTILS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <sys/socket.h>
#include <signal.h>
#include <unistd.h>

/**
 * @brief Reliably sends a buffer of a specific size over a socket.
 * @param socket_fd The socket file descriptor.
 * @param buffer The data to send.
 * @param size The number of bytes to send.
 * @return true on success, false on failure.
 */
static inline bool send_all(int socket_fd, const void* buffer, size_t size) {
    const char* ptr = (const char*)buffer;
    size_t total_sent = 0;
    while (total_sent < size) {
        // Avoid process termination on EPIPE by disabling SIGPIPE for this send
        #ifdef MSG_NOSIGNAL
        ssize_t sent = send(socket_fd, ptr + total_sent, size - total_sent, MSG_NOSIGNAL);
        #else
        ssize_t sent = send(socket_fd, ptr + total_sent, size - total_sent, 0);
        #endif
        if (sent <= 0) {
            // 0 means connection closed, -1 is an error
            perror("send_all");
            return false;
        }
        total_sent += (size_t)sent;
    }
    return true;
}

/**
 * @brief Reliably receives a specific number of bytes from a socket.
 * @param socket_fd The socket file descriptor.
 * @param buffer The buffer to fill.
 * @param size The number of bytes to receive.
 * @return true on success, false on failure (e.g., connection closed).
 */
static inline bool recv_all(int socket_fd, void* buffer, size_t size) {
    char* ptr = (char*)buffer;
    size_t total_received = 0;
    while (total_received < size) {
        ssize_t received = recv(socket_fd, ptr + total_received, size - total_received, 0);
        if (received <= 0) {
            // 0 means connection closed, -1 is an error
            if (received == 0) {
                // Connection closed gracefully
                return false;
            }
            perror("recv_all");
            return false;
        }
        total_received += (size_t)received;
    }
    return true;
}

#endif // NETWORK_UTILS_H
