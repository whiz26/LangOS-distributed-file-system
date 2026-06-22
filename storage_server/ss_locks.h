#ifndef SS_LOCKS_H
#define SS_LOCKS_H

// Initialize lock structures (if needed, though statically initialized in .c is fine)
void init_sentence_locks(void);

int sentence_lock_find(const char* filename, int idx);
int sentence_lock_acquire_nowait_owner(const char* filename, int idx, int owner_fd);
int sentence_lock_owned_by(const char* filename, int idx, int owner_fd);
void sentence_lock_release(const char* filename, int idx);
void sentence_lock_release_all_for_owner(int owner_fd);
int sentence_lock_find_for_owner(const char* filename, int owner_fd);
void sentence_lock_shift_from(const char* filename, int from_index, int delta);
int sentence_lock_any_from(const char* filename, int from_index);
int sentence_lock_any_for_file(const char* filename);

#endif // SS_LOCKS_H
