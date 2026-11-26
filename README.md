# Chat System with Message Queues (System V, C, Linux)

## 1) Project Overview

Multi-user chat system based on **chat rooms**, implemented in **C** using **System V message queues**.  
A central **server** manages rooms and message routing, while multiple **clients** can **create/join** rooms and **send/receive** messages in real time.  
Target platform: **Linux**.

- **IPC**: System V message queues (`msgget`, `msgrcv`, `msgsnd`, `msgctl`)
- **Topology**: 1 server ↔ N clients
- **Rooms**: created on demand with `join <RoomName>`; multiple rooms supported simultaneously
- **Messaging**: broadcast to all members of a room (excluding the sender)
- **Concurrency**: multi-client concurrency via IPC; clients are multithreaded

---

## 2) Requirements

- **Linux** (tested on Debian/Ubuntu-based distributions)
- **gcc**, **make**
- Permissions to create/use System V message queues
- Useful administration tools:

```bash
ipcs -q            # list active message queues
ipcrm -q <MSQID>   # remove a queue by ID
````

---

## 3) Repository Structure

```
.
├── cliente.c     # Interactive console client
├── servidor.c    # Server: room management and message routing
├── Makefile      # Build rules
└── README.md     # This document
```

---

## 4) Build Instructions

From the project root directory:

```bash
make clean
make
```

Expected outputs:

* `./servidor`
* `./cliente`

---

## 5) Running the System

### 5.1 Server

```bash
./servidor
```

The server waits for client activity and logs room creation, user joins, and message delivery to the console.

### 5.2 Clients (one terminal per client)

```bash
./cliente <Username>
```

Interactive client commands:

```
join <Room>        Join or create a room (also switches to it)
 /switch <Room>    Switch the active room (shortcut for join)
 leave             Leave the current room
 /list             List active rooms
 /who              List users in the current room
 <text>            Send a message to the active room
 Ctrl+C            Exit the client and release resources
```

### 5.3 Quick Example

Terminal A:

```
./cliente Maria
Welcome, Maria.
join General
Hello everyone in General
```

Terminal B:

```
./cliente Juan
Welcome, Juan.
join General
Hi Maria
/who
```

Terminal C:

```
./cliente Camila
join Sports
/list
/switch General
Now I am with Maria and Juan
```

---

## 6) Design and Architecture

### 6.1 Components

**Server**

* Maintains a registry of active **rooms** and their **members**
* Receives **client-to-server messages** from room queues and redistributes them
* Automatically creates a room upon the first `join <Room>` request

**Client**

* Owns a **private message queue** to receive messages from the server
* Sends commands and chat messages to the corresponding room queue
* Runs a dedicated **receiver thread** to listen for incoming messages

---

### 6.2 Message Structure (Conceptual)

The `mtype` field is used to distinguish logical message directions:

* `MT_C2S = 1` → Client → Server (join, leave, chat text)
* `MT_S2C = 2` → Server → Client (broadcasted chat messages)

---

### 6.3 Concurrency Model

* The system supports **concurrent multi-client communication**
* Concurrency is achieved through:

  * Independent System V message queues
  * A **multithreaded client**, where:

    * One thread handles user input and message sending
    * Another thread continuously receives messages from the private queue
* This allows sending and receiving messages simultaneously without blocking

---

### 6.4 Error Handling

* **Non-existent room**: `join` creates the room automatically
* **Leave without room**: client receives a warning message
* **IPC errors**: detected and reported by the server
* **Client/server termination**:

  * Signal handlers (`SIGINT`) ensure cleanup using `msgctl(..., IPC_RMID, ...)`

---

## 7) Code Quality

* **Modularity**: clear separation of room handling, messaging, and cleanup logic
* **Readability**: consistent naming, comments, and use of constants for message types
* **Efficiency**: lightweight messages; broadcasts limited to room members
* **Robustness**: tested with multiple clients and rapid message exchanges

---

## 8) Functional Tests (All Supported)

1. **Basic messaging**: two clients in the same room see each other’s messages
2. **Isolation**: clients in different rooms do not receive cross-room messages
3. **Join/Leave**: switch rooms using `leave` followed by `join`
4. **Multiple rooms**: create and use several rooms concurrently
5. **Stress test**: 5–10 clients sending messages rapidly
6. **Resilience**: abrupt client exit does not affect remaining clients
7. **Cleanup**: stopping the server removes all message queues (`ipcs -q`)

---

## 9) System V Message Queue Usage

* Create/get queue: `msgget(key_t key, int msgflg)`
* Send message: `msgsnd(int msqid, const void *msgp, size_t msgsz, int msgflg)`
* Receive message: `msgrcv(int msqid, void *msgp, size_t msgsz, long msgtyp, int msgflg)`
* Remove queue: `msgctl(int msqid, IPC_RMID, NULL)`

**Keys**: generated using `ftok()` and managed by the server to map rooms to queues.

---

## 10) Signals and Resource Cleanup

* `SIGINT` (Ctrl+C) is handled by both server and clients
* Message queues are removed using `msgctl(..., IPC_RMID, ...)`
* Client threads terminate gracefully upon exit

---

## 11) Troubleshooting

* **Lingering queues**: use `ipcs -q` and `ipcrm -q <id>`
* **Permission issues**: verify user permissions and kernel limits
* **Queue full (EAGAIN)**: retry or adjust system limits if necessary
* **Spaces in names**: usernames and room names should not contain spaces

---

## 12) Implemented Extensions

* `/list` command to list active rooms
* `/who` command to list users in the current room
* `/switch` command to change rooms without leaving explicitly
---

## License

MIT, see [LICENSE](LICENSE).
