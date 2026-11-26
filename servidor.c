/*
    servidor.c - Sistema de chat con colas System V (C, Linux)
    - Usa una cola global de control
    - Una cola por sala para recibir mensajes C2S (Cliente -> Servidor)
    - Difusión a clientes por UNICAST a la cola privada de cada cliente (evita "tragarse" mensajes)
    - /list, /who; JOIN responde siempre (permite "cambiar de sala")
    Compilar: gcc servidor.c -o servidor -Wall -Wextra -O2
    Ejecutar: ./servidor
*/

#define _XOPEN_SOURCE 700
#define _DEFAULT_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <unistd.h>

#define MAX_SALAS  32
#define MAX_USUARIOS_POR_SALA 64
#define MAX_TEXTO 512
#define MAX_NOMBRE 50

// Ruta base para ftok (debe existir)
#define CTRL_PATH "/tmp/chatmq.ctrl"
#define CTRL_PROJ 'A'

// Tipos de mensaje (mtype)
#define MT_C2S 1   // Cliente -> Servidor (solo el servidor los lee en colas de sala)
#define MT_S2C 2   // Servidor -> Cliente  (el servidor los envía a colas privadas de cliente)

// Códigos de operación
enum {
    OP_JOIN = 1,
    OP_JOIN_RESP = 2,
    OP_MSG = 3,
    OP_LEAVE = 4,
    OP_LIST = 5,
    OP_WHO = 6,
    OP_LIST_RESP = 7,
    OP_WHO_RESP = 8
};

struct mensaje {
    long mtype;                 // Tipo de mensaje SysV
    int  op;                    // operación (JOIN, MSG, etc.)
    int  client_qid;            // cola privada del cliente (para respuestas/unicast)
    key_t sala_key;             // clave ftok() de la sala (en JOIN_RESP)
    char remitente[MAX_NOMBRE]; // nombre del usuario
    char sala[MAX_NOMBRE];      // nombre de sala
    char texto[MAX_TEXTO];      // contenido
};

struct usuario {
    char nombre[MAX_NOMBRE];
    int  qid_rx;                // cola privada del cliente donde el servidor le envía chat
};

struct sala {
    char nombre[MAX_NOMBRE];
    key_t key;                  // key de la cola de la sala
    int   qid;                  // qid de la cola de la sala (solo C2S)
    int   num_usuarios;
    struct usuario usuarios[MAX_USUARIOS_POR_SALA];
};

static int qid_ctrl = -1;
static struct sala salas[MAX_SALAS];
static int num_salas = 0;

static void asegurar_ctrl_path(void);
static void on_sigint(int sig);
static void cleanup(void);
static int  buscar_sala(const char *nombre);
static int  crear_sala(const char *nombre);
static int  upsert_usuario(int idx_sala, const char *usuario, int qid_rx); // 0 agregado, 1 actualizado, -1 error
static void eliminar_usuario(int idx_sala, const char *usuario);
static void broadcast_unicast(int idx_sala, const struct mensaje *m);
static void responder_list(int client_qid);
static void responder_who(int client_qid, const char *nombre_sala);

int main(void) {
    signal(SIGINT, on_sigint);
    asegurar_ctrl_path();

    key_t key_ctrl = ftok(CTRL_PATH, CTRL_PROJ);
    if (key_ctrl == (key_t)-1) { perror("ftok ctrl"); exit(1); }
    qid_ctrl = msgget(key_ctrl, IPC_CREAT | 0666);
    if (qid_ctrl == -1) { perror("msgget ctrl"); exit(1); }

    printf("Servidor de chat iniciado. Esperando clientes...\n");

    for (;;) {
        // 1) Drenar cola de control (JOIN/LEAVE/LIST/WHO)
        for (;;) {
            struct mensaje m;
            ssize_t n = msgrcv(qid_ctrl, &m, sizeof(m) - sizeof(long), 0, IPC_NOWAIT);
            if (n < 0) {
                if (errno != ENOMSG) perror("msgrcv ctrl");
                break;
            }

            switch (m.op) {
                case OP_JOIN: {
                    int idx = buscar_sala(m.sala);
                    if (idx == -1) {
                        idx = crear_sala(m.sala);
                        if (idx == -1) {
                            fprintf(stderr, "No se pudo crear la sala %s\n", m.sala);
                            struct mensaje r = (struct mensaje){0};
                            r.mtype = 1; r.op = OP_JOIN_RESP; r.sala_key = (key_t)-1;
                            snprintf(r.texto, MAX_TEXTO, "ERROR: No se pudo crear la sala '%s'", m.sala);
                            if (m.client_qid > 0) msgsnd(m.client_qid, &r, sizeof(r) - sizeof(long), 0);
                            break;
                        }
                        printf("Nueva sala creada: %s\n", salas[idx].nombre);
                    }

                    int status = upsert_usuario(idx, m.remitente, m.client_qid);
                    if (status >= 0) { // 0 agregado, 1 actualizado (ya estaba)
                        if (status == 0) {
                            printf("Usuario %s agregado a la sala %s\n", m.remitente, salas[idx].nombre);
                        } else {
                            printf("Usuario %s ya estaba en la sala %s (actualizada su cola privada)\n",
                                   m.remitente, salas[idx].nombre);
                        }
                        struct mensaje r = (struct mensaje){0};
                        r.mtype = 1;
                        r.op = OP_JOIN_RESP;
                        r.sala_key = salas[idx].key;
                        snprintf(r.sala, MAX_NOMBRE, "%s", salas[idx].nombre);
                        snprintf(r.texto, MAX_TEXTO, "%s %s",
                                 (status == 0) ? "Te has unido a la sala:" : "Has cambiado a la sala:",
                                 salas[idx].nombre);
                        if (m.client_qid > 0) {
                            if (msgsnd(m.client_qid, &r, sizeof(r) - sizeof(long), 0) == -1) {
                                perror("msgsnd JOIN_RESP");
                            }
                        }
                    } else {
                        fprintf(stderr, "Sala llena o error al unir %s a %s\n", m.remitente, m.sala);
                    }
                } break;

                case OP_LEAVE: {
                    int idx = buscar_sala(m.sala);
                    if (idx != -1) eliminar_usuario(idx, m.remitente);
                } break;

                case OP_LIST: {
                    if (m.client_qid > 0) responder_list(m.client_qid);
                } break;

                case OP_WHO: {
                    if (m.client_qid > 0) responder_who(m.client_qid, m.sala);
                } break;

                default:
                    break;
            }
        }

        // 2) Drenar colas de salas (mensajes de clientes a servidor)
        for (int i = 0; i < num_salas; ++i) {
            for (;;) {
                struct mensaje sm;
                ssize_t k = msgrcv(salas[i].qid, &sm, sizeof(sm) - sizeof(long), MT_C2S, IPC_NOWAIT);
                if (k >= 0) {
                    if (sm.op == OP_MSG) {
                        // retransmitir por UNICAST a la cola privada de cada usuario
                        broadcast_unicast(i, &sm);
                        printf("[%s] %s: %s\n", salas[i].nombre, sm.remitente, sm.texto);
                    }
                } else {
                    if (errno != ENOMSG) perror("msgrcv sala");
                    break; // no hay más pendientes
                }
            }
        }

        usleep(2000); // evitar 100% CPU
    }

    return 0;
}

static void asegurar_ctrl_path(void) {
    FILE *f = fopen(CTRL_PATH, "ab+");
    if (f) fclose(f);
}

static void on_sigint(int sig) {
    (void)sig;
    puts("\nCerrando servidor y limpiando colas...");
    cleanup();
    exit(0);
}

static void cleanup(void) {
    if (qid_ctrl != -1) { msgctl(qid_ctrl, IPC_RMID, NULL); qid_ctrl = -1; }
    for (int i = 0; i < num_salas; ++i) {
        if (salas[i].qid != -1) { msgctl(salas[i].qid, IPC_RMID, NULL); salas[i].qid = -1; }
    }
}

static int buscar_sala(const char *nombre) {
    for (int i = 0; i < num_salas; ++i)
        if (strncmp(salas[i].nombre, nombre, MAX_NOMBRE) == 0) return i;
    return -1;
}

static int crear_sala(const char *nombre) {
    if (num_salas >= MAX_SALAS) return -1;
    unsigned char proj = (unsigned char)(100 + num_salas);
    key_t key = ftok(CTRL_PATH, proj);
    if (key == (key_t)-1) { perror("ftok sala"); return -1; }
    int qid = msgget(key, IPC_CREAT | 0666);
    if (qid == -1) { perror("msgget sala"); return -1; }

    struct sala *s = &salas[num_salas];
    memset(s, 0, sizeof(*s));
    snprintf(s->nombre, MAX_NOMBRE, "%s", nombre);
    s->key = key;
    s->qid = qid;
    s->num_usuarios = 0;

    return num_salas++;
}

// Inserta o actualiza usuario por nombre, guarda su cola privada qid_rx
// Devuelve: 0 si lo agregó, 1 si ya estaba y solo actualizó qid_rx, -1 si error/lleno
static int upsert_usuario(int idx_sala, const char *usuario, int qid_rx) {
    if (idx_sala < 0 || idx_sala >= num_salas) return -1;
    struct sala *s = &salas[idx_sala];

    for (int i = 0; i < s->num_usuarios; ++i) {
        if (strncmp(s->usuarios[i].nombre, usuario, MAX_NOMBRE) == 0) {
            s->usuarios[i].qid_rx = qid_rx; // actualizar cola privada
            return 1;
        }
    }
    if (s->num_usuarios >= MAX_USUARIOS_POR_SALA) return -1;

    snprintf(s->usuarios[s->num_usuarios].nombre, MAX_NOMBRE, "%s", usuario);
    s->usuarios[s->num_usuarios].qid_rx = qid_rx;
    s->num_usuarios++;
    return 0;
}

static void eliminar_usuario(int idx_sala, const char *usuario) {
    if (idx_sala < 0 || idx_sala >= num_salas) return;
    struct sala *s = &salas[idx_sala];
    for (int i = 0; i < s->num_usuarios; ++i) {
        if (strncmp(s->usuarios[i].nombre, usuario, MAX_NOMBRE) == 0) {
            for (int j = i + 1; j < s->num_usuarios; ++j) s->usuarios[j-1] = s->usuarios[j];
            s->num_usuarios--;
            printf("Usuario %s salió de %s\n", usuario, s->nombre);
            break;
        }
    }
}

static void broadcast_unicast(int idx_sala, const struct mensaje *m) {
    if (idx_sala < 0 || idx_sala >= num_salas) return;
    struct sala *s = &salas[idx_sala];

    for (int i = 0; i < s->num_usuarios; ++i) {
        if (strncmp(s->usuarios[i].nombre, m->remitente, MAX_NOMBRE) == 0) continue;

        struct mensaje out = *m;
        out.mtype = MT_S2C;  // Servidor → Cliente
        int qid_rx = s->usuarios[i].qid_rx;
        if (qid_rx <= 0) continue;

        if (msgsnd(qid_rx, &out, sizeof(out) - sizeof(long), 0) == -1) {
            // Si el cliente ya cerró su cola (EIDRM), lo ignoramos
            // perror("msgsnd unicast");
            (void)0;
        }
    }
}

static void responder_list(int client_qid) {
    struct mensaje r = (struct mensaje){0};
    r.mtype = 1;
    r.op = OP_LIST_RESP;

    if (num_salas == 0) {
        snprintf(r.texto, MAX_TEXTO, "(sin salas)");
    } else {
        size_t used = 0;
        for (int i = 0; i < num_salas; ++i) {
            int n = snprintf(r.texto + used, MAX_TEXTO - used,
                             "%s (%d)\n", salas[i].nombre, salas[i].num_usuarios);
            if (n < 0 || (size_t)n >= MAX_TEXTO - used) break;
            used += (size_t)n;
        }
        if (used == 0) snprintf(r.texto, MAX_TEXTO, "(sin salas)");
    }
    msgsnd(client_qid, &r, sizeof(r) - sizeof(long), 0);
}

static void responder_who(int client_qid, const char *nombre_sala) {
    struct mensaje r = (struct mensaje){0};
    r.mtype = 1;
    r.op = OP_WHO_RESP;

    int idx = buscar_sala(nombre_sala);
    if (idx == -1) {
        snprintf(r.texto, MAX_TEXTO, "Sala no encontrada: %s", nombre_sala);
        msgsnd(client_qid, &r, sizeof(r) - sizeof(long), 0);
        return;
    }

    if (salas[idx].num_usuarios == 0) {
        snprintf(r.texto, MAX_TEXTO, "(sin usuarios en %s)", nombre_sala);
        msgsnd(client_qid, &r, sizeof(r) - sizeof(long), 0);
        return;
    }

    size_t used = 0;
    for (int i = 0; i < salas[idx].num_usuarios; ++i) {
        int n = snprintf(r.texto + used, MAX_TEXTO - used, "%s\n", salas[idx].usuarios[i].nombre);
        if (n < 0 || (size_t)n >= MAX_TEXTO - used) break;
        used += (size_t)n;
    }
    msgsnd(client_qid, &r, sizeof(r) - sizeof(long), 0);
}