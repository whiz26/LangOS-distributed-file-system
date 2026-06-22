#ifndef SS_NM_HANDLER_H
#define SS_NM_HANDLER_H

// Thread entry point for listening to Name Server commands
// arg is expected to be a pointer to int (the nm_socket)
void* listen_to_nm(void* arg);

#endif // SS_NM_HANDLER_H
