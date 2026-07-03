# LangOS — Distributed File Collaboration System

A distributed file system built in C that lets multiple users create, read, write, and manage files across networked storage nodes — with real-time concurrent editing, access control, and version history.

## What It Does

- **Multiple users** can work on the same file at the same time without overwriting each other
- **Files are distributed** across multiple storage servers, with a central name server routing requests
- **Fine-grained permissions** — control who can read, write, or own each file
- **Version control** — undo changes, create named checkpoints, and revert to any saved state
- **Trash recovery** — deleted files go to trash and can be recovered
- **Live streaming** — stream file contents in real time
- **Script execution** — run stored scripts directly from the system

## Architecture

The system has three components that communicate over a custom binary protocol:

```
┌──────────┐       ┌──────────────┐       ┌──────────────────┐
│  Client   │◄────►│  Name Server  │◄────►│  Storage Server   │
│   (CLI)   │      │   (Router)    │      │  (File Storage)   │
└──────────┘       └──────────────┘       └──────────────────┘
```

**Name Server** — The brain of the system. It keeps track of all files, all users, and which storage server holds what. When a client wants to do something with a file, it asks the name server first. Uses hash-based indexing for fast O(1) file lookups.

**Storage Server** — Where files actually live. Handles all file operations (read, write, delete), enforces access rules, manages locks for concurrent editing, and maintains version history. You can run multiple storage servers to distribute files.

**Client** — An interactive command-line interface. Connect to the system, authenticate with a username, and run commands to manage files.

## How It Works Under The Hood

**Custom Binary Protocol** — All communication uses size-prefixed binary messages. This avoids issues with delimiters and lets us transmit any file content reliably.

**Sentence-Level Locking** — When you edit a file, the system splits it into sentences (using `.`, `!`, `?` as delimiters). Each sentence gets its own lock, so multiple users can edit different parts of the same file simultaneously without conflicts.

**Hash-Based File Registry** — The name server uses FNV-1a hashing to map filenames to storage servers in O(1) time.

**Persistent Metadata** — Every file tracks its owner, creation/modification timestamps, and access control lists. This metadata is stored alongside the file content.

## Build & Run

```bash
# Build everything
make

# Start the name server (must be first)
./name_server

# Start one or more storage servers (each on a different port)
./storage_server 9001
./storage_server 9002

# Connect as a client
./client
```

## Commands

| Command | What it does |
|---------|-------------|
| `CREATE <filename>` | Create a new file |
| `READ <filename>` | Read file contents |
| `WRITE <filename> <sentence_index>` | Edit a specific sentence in a file |
| `DELETE <filename>` | Move a file to trash |
| `CLEAR <filename>` | Clear all contents of a file |
| `VIEW` | List all accessible files |
| `INFO <filename>` | Show file metadata and permissions |
| `ADDACCESS -R/-W <filename> <user>` | Grant read/write access to a user |
| `REMACCESS -R/-W <filename> <user>` | Revoke access from a user |
| `UNDO <filename>` | Undo the last change |
| `CHECKPOINT CREATE <filename> <tag>` | Save a named snapshot |
| `CHECKPOINT REVERT <filename> <tag>` | Restore a file to a saved snapshot |
| `CHECKPOINT LIST <filename>` | List all saved snapshots |
| `STREAM <filename>` | Stream file contents live |
| `EXEC <filename>` | Execute file contents as shell commands |
| `TRASH LIST` | View deleted files |
| `TRASH RECOVER <filename>` | Recover a deleted file |
| `TRASH EMPTY` | Permanently delete all trashed files |

## Project Structure

```
├── protocol.h              # Shared protocol definitions and message types
├── common/
│   ├── common.h            # Common includes
│   ├── logging.h           # Logging utilities
│   ├── network_utils.h     # Socket helpers
│   └── string_utils.h      # String manipulation helpers
├── name_server/
│   ├── nm_main.c           # Entry point
│   ├── nm_connection.c/h   # Connection management
│   ├── nm_registry.c/h     # File-to-server mapping
│   ├── nm_users.c/h        # User tracking
│   ├── nm_cmd_handler.c/h  # Command routing
│   └── nm_cmd_client.c/h   # Client command processing
├── storage_server/
│   ├── ss_main.c           # Entry point
│   ├── ss_file_ops.c/h     # File read/write/delete
│   ├── ss_sentence.c/h     # Sentence parsing and editing
│   ├── ss_locks.c/h        # Sentence-level locking
│   ├── ss_acl.c/h          # Access control lists
│   ├── ss_undo.c/h         # Undo support
│   ├── ss_checkpoint.c/h   # Named checkpoints
│   ├── ss_trash.c/h        # Trash bin / recovery
│   ├── ss_access_request.c/h # Access request workflow
│   ├── ss_client_handler.c/h # Client request handling
│   ├── ss_nm_handler.c/h   # Name server request handling
│   └── ss_helpers.c/h      # Utility functions
├── client.c                # Interactive client CLI
├── storage_server.c        # Monolithic storage server (legacy)
├── Makefile                # Build configuration
└── .gitignore
```

## Known Limitations

- **Single name server** — no replication or automatic failover
- **No authentication** — users are identified by username only, no passwords
- **No data replication** — files exist on a single storage server
- **Single-level undo** — only the most recent change can be undone
- **POSIX only** — relies on POSIX APIs (Linux/macOS)
