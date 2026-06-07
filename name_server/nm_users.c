#include "nm_users.h"
#include "../protocol.h"
#include <string.h>
#include <pthread.h>
#include <stdio.h>

static char historical_users[MAX_HISTORICAL_USERS][MAX_USERNAME_LEN];
static int historical_user_count = 0;
static pthread_mutex_t historical_users_mutex = PTHREAD_MUTEX_INITIALIZER;

void nm_users_init(void) {
    historical_user_count = 0;
}

void nm_users_add(const char* username) {
    if (!username || !*username) return;
    pthread_mutex_lock(&historical_users_mutex);
    int found = 0;
    for (int i = 0; i < historical_user_count; i++) {
        if (strncmp(historical_users[i], username, MAX_USERNAME_LEN) == 0) {
            found = 1;
            break;
        }
    }
    if (!found && historical_user_count < MAX_HISTORICAL_USERS) {
        strncpy(historical_users[historical_user_count], username, MAX_USERNAME_LEN-1);
        historical_users[historical_user_count][MAX_USERNAME_LEN-1] = '\0';
        historical_user_count++;
    }
    pthread_mutex_unlock(&historical_users_mutex);
}

int nm_users_is_registered(const char* username) {
    if (!username || !*username) return 0;
    int found = 0;
    pthread_mutex_lock(&historical_users_mutex);
    for (int i = 0; i < historical_user_count; i++) {
        if (strncmp(historical_users[i], username, MAX_USERNAME_LEN) == 0) {
            found = 1;
            break;
        }
    }
    pthread_mutex_unlock(&historical_users_mutex);
    return found;
}

int nm_users_get_all(char* output, int max_len) {
    int offset = 0;
    pthread_mutex_lock(&historical_users_mutex);
    for (int i = 0; i < historical_user_count; i++) {
        int n = snprintf(output + offset, max_len - offset, "%s\n", historical_users[i]);
        if (n < 0 || n >= (max_len - offset)) {
            break;
        }
        offset += n;
    }
    pthread_mutex_unlock(&historical_users_mutex);
    return offset;
}
