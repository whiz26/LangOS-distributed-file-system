#ifndef NM_REGISTRY_H
#define NM_REGISTRY_H

#include "../protocol.h"

// Info the NM keeps about each connection (forward declaration or abstract)
// Actually we only need ss_slot here
// File record structure
typedef struct {
    char filename[MAX_FILENAME_LEN];
    char owner[MAX_USERNAME_LEN];
    int ss_slot; // which storage server holds this file
    // Cached metadata for INFO/VIEW (populated from SS during refresh)
    long long created;
    long long updated;
    long long size_bytes;
    long long words_cnt;
    long long chars_cnt;
    long long last_access;
    long long last_modified;
    char readers[1024];
    char writers[1024];
    char info_str[2048]; // raw INFO payload for direct responses
} FileRecord;

void nm_registry_init(void);

// Adds a file to the registry if it doesn't already exist.
void nm_registry_add_file_if_absent(const char* filename, const char* owner, int ss_slot);

// Removes a file from the registry
void nm_registry_remove_file(const char* filename);

// Finds a file record. Returns a copy of the record if found, or 0 on failure.
int nm_registry_get_file(const char* filename, FileRecord* out_record);

// Get the SS slot for a file
int nm_registry_get_ss_for_file(const char* filename);

// Get a list of files accessible to 'username'. Updates output string.
// If include_size is 1, appends size (if known). 
// Returns the number of bytes written.
int nm_registry_list_files_for_user(const char* username, int include_size, char* output, int max_len);

// Populates cached info into a file record
void nm_registry_update_file_info(const char* filename, const MsgInfoResponse* info);

// Allows iterating through all file records safely
int nm_registry_get_all_records(FileRecord* out_records, int max_records);
int nm_registry_get_count(void);

// Sync registry with all storage servers
void nm_registry_refresh_from_ss(void);

// Sync a single file with its owning storage server
void nm_registry_update_one_from_ss(int ss_slot, const char* filename);

#endif // NM_REGISTRY_H
