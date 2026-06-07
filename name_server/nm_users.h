#ifndef NM_USERS_H
#define NM_USERS_H

#define MAX_HISTORICAL_USERS 1024

void nm_users_init(void);
void nm_users_add(const char* username);
int nm_users_is_registered(const char* username);

// Appends a list of users to the output string, returns number of users added
// or the number of bytes written
int nm_users_get_all(char* output, int max_len);

#endif // NM_USERS_H
