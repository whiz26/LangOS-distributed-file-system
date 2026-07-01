CC := cc
CFLAGS := -std=c11 -Wall -Wextra -pedantic -O2 -pthread
LDFLAGS := -pthread

BINARIES := name_server storage_server client

all: $(BINARIES)

NM_SRCS := \
	name_server/nm_main.c \
	name_server/nm_cmd_handler.c \
	name_server/nm_connection.c \
	name_server/nm_helpers.c \
	name_server/nm_registry.c \
	name_server/nm_users.c

name_server: $(NM_SRCS) protocol.h
	$(CC) $(CFLAGS) -o $@ $(NM_SRCS) $(LDFLAGS)

SS_SRCS := \
	storage_server/ss_main.c \
	storage_server/ss_client_handler.c \
	storage_server/ss_nm_handler.c \
	storage_server/ss_locks.c \
	storage_server/ss_file_ops.c \
	storage_server/ss_sentence.c \
	storage_server/ss_acl.c \
	storage_server/ss_undo.c \
	storage_server/ss_trash.c \
	storage_server/ss_checkpoint.c \
	storage_server/ss_access_request.c \
	storage_server/ss_helpers.c

storage_server: $(SS_SRCS) protocol.h
	$(CC) $(CFLAGS) -o $@ $(SS_SRCS) $(LDFLAGS)
client: client.c protocol.h
	$(CC) $(CFLAGS) -o $@ client.c $(LDFLAGS)

clean:
	rm -f $(BINARIES) nm.log ss.log

.PHONY: all clean