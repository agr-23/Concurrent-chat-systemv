// cliente.c — Cliente con /list, /who y /switch; recepción por cola privada
// - Envía MSG a la cola de la sala (C2S)
// - Recibe chat por su cola privada (S2C) -> nadie compite por mensajes
// Compilar:  gcc cliente.c -o cliente -lpthread -Wall -Wextra -O2
// Uso:       ./cliente <Nombre>

#define _XOPEN_SOURCE 700
#define _DEFAULT_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <signal.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <unistd.h>
#include <fcntl.h>
#include <ctype.h>

#define MAX_TEXTO  512
#define MAX_NOMBRE 50

// Debe coincidir con servidor.c
#define CTRL_PATH "/tmp/chatmq.ctrl"
#define CTRL_PROJ 'A'

// Tipos de mensaje (mtype)
#define MT_C2S 1   // Cliente -> Servidor (en cola de sala)
#define MT_S2C 2   // Servidor -> Cliente  (en cola privada del cliente)

// Operaciones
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
    long mtype;
    int  op;
    int  client_qid;      // cola privada para respuestas y chat
    key_t sala_key;       // key de la sala devuelta en JOIN_RESP
    char remitente[MAX_NOMBRE];
    char sala[MAX_NOMBRE];
    char texto[MAX_TEXTO];
};

// Estado
static int qid_ctrl = -1;   // cola control (servidor)
static int qid_priv = -1;   // cola privada del cliente (respuestas y chat S2C)
static int qid_sala = -1;   // cola de la sala actual (solo para enviar C2S)
static char usuario[MAX_NOMBRE];
static char sala_actual[MAX_NOMBRE] = "";
static volatile int running = 1;

static void *hilo_receptor(void *arg);
static void on_sigint(int sig);

static void trim(char *s) {
    if (!s) return;
    size_t n = strlen(s);
    while (n && isspace((unsigned char)s[n-1])) s[--n] = '\0';
    size_t i = 0; while (s[i] && isspace((unsigned char)s[i])) i++;
    if (i) memmove(s, s+i, strlen(s+i)+1);
}

static void print_help(void) {
    puts("Comandos:");
    puts("  join <Sala>   - Unirse/crear sala (también cambia de sala si ya eres miembro)");
    puts("  /switch <Sala>- Cambiar la sala activa (atajo de join)");
    puts("  leave         - Salir de la sala actual");
    puts("  /list         - Listar salas activas");
    puts("  /who          - Listar usuarios en la sala actual");
    puts("  <texto>       - Enviar mensaje a la sala actual");
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Uso: %s <nombre_usuario>\n", argv[0]);
        return 1;
    }
    snprintf(usuario, MAX_NOMBRE, "%s", argv[1]);
    signal(SIGINT, on_sigint);

    // Conectar cola de control
    key_t key_ctrl = ftok(CTRL_PATH, CTRL_PROJ);
    if (key_ctrl == (key_t)-1) { perror("ftok ctrl"); return 1; }
    qid_ctrl = msgget(key_ctrl, 0666);
    if (qid_ctrl == -1) { perror("msgget ctrl"); return 1; }

    // Cola privada para respuestas y chat S2C
    qid_priv = msgget(IPC_PRIVATE, IPC_CREAT | 0666);
    if (qid_priv == -1) { perror("msgget priv"); return 1; }

    printf("Bienvenido, %s.\n", usuario);
    print_help();

    pthread_t rx;
    if (pthread_create(&rx, NULL, hilo_receptor, NULL) != 0) {
        perror("pthread_create");
        return 1;
    }

    // Entrada robusta
    FILE *in = stdin;
    if (!isatty(STDIN_FILENO)) {
        in = fopen("/dev/tty", "r");
        if (!in) { perror("No hay TTY interactivo disponible"); running = 0; }
    }

    char linea[MAX_TEXTO];

    while (running) {
        printf("> ");
        fflush(stdout);

        if (!fgets(linea, sizeof(linea), in)) {
            if (in != stdin) { puts("\nEntrada cerrada. Saliendo cliente..."); break; }
            in = fopen("/dev/tty", "r");
            if (!in) { puts("\nNo se pudo reabrir /dev/tty. Saliendo cliente..."); break; }
            continue;
        }

        linea[strcspn(linea, "\n")] = '\0';
        trim(linea);
        if (linea[0] == '\0') continue;

        // ----- Comandos -----
        if (strncmp(linea, "join ", 5) == 0) {
            char nombre_sala[MAX_NOMBRE] = {0};
            snprintf(nombre_sala, MAX_NOMBRE, "%s", linea + 5);
            trim(nombre_sala);
            if (!*nombre_sala) { puts("Uso: join <Sala>"); continue; }

            struct mensaje m = (struct mensaje){0};
            m.mtype = 1; // control
            m.op = OP_JOIN;
            m.client_qid = qid_priv;
            snprintf(m.remitente, MAX_NOMBRE, "%s", usuario);
            snprintf(m.sala, MAX_NOMBRE, "%s", nombre_sala);

            if (msgsnd(qid_ctrl, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd JOIN");
                continue;
            }

            struct mensaje r;
            if (msgrcv(qid_priv, &r, sizeof(r) - sizeof(long), 0, 0) == -1) {
                perror("msgrcv JOIN_RESP");
                continue;
            }
            if (r.op != OP_JOIN_RESP || r.sala_key == (key_t)-1) {
                puts("Error al unirse/cambiar a la sala.");
                continue;
            }

            int nuevo_qid_sala = msgget(r.sala_key, 0666);
            if (nuevo_qid_sala == -1) { perror("msgget sala"); continue; }

            qid_sala = nuevo_qid_sala;                     // para ENVIAR
            snprintf(sala_actual, MAX_NOMBRE, "%s", r.sala);
            printf("%s\n", r.texto);

        } else if (strncmp(linea, "/switch ", 8) == 0 || strncmp(linea, "switch ", 7) == 0) {
            const char *arg = (linea[0] == '/') ? linea + 8 : linea + 7;
            char nombre_sala[MAX_NOMBRE] = {0};
            snprintf(nombre_sala, MAX_NOMBRE, "%s", arg);
            trim(nombre_sala);
            if (!*nombre_sala) { puts("Uso: /switch <Sala>"); continue; }

            struct mensaje m = (struct mensaje){0};
            m.mtype = 1;
            m.op = OP_JOIN;
            m.client_qid = qid_priv;
            snprintf(m.remitente, MAX_NOMBRE, "%s", usuario);
            snprintf(m.sala, MAX_NOMBRE, "%s", nombre_sala);

            if (msgsnd(qid_ctrl, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd SWITCH/JOIN");
                continue;
            }

            struct mensaje r;
            if (msgrcv(qid_priv, &r, sizeof(r) - sizeof(long), 0, 0) == -1) {
                perror("msgrcv SWITCH_RESP");
                continue;
            }
            if (r.op != OP_JOIN_RESP || r.sala_key == (key_t)-1) {
                puts("No se pudo cambiar de sala.");
                continue;
            }

            int nuevo_qid_sala = msgget(r.sala_key, 0666);
            if (nuevo_qid_sala == -1) { perror("msgget sala"); continue; }

            qid_sala = nuevo_qid_sala;                     // para ENVIAR
            snprintf(sala_actual, MAX_NOMBRE, "%s", r.sala);
            printf("Cambiado a la sala: %s\n", r.sala);

        } else if (strcmp(linea, "leave") == 0) {
            if (!*sala_actual || qid_sala == -1) { puts("No estás en ninguna sala."); continue; }

            struct mensaje m = (struct mensaje){0};
            m.mtype = 1; // control
            m.op = OP_LEAVE;
            snprintf(m.remitente, MAX_NOMBRE, "%s", usuario);
            snprintf(m.sala, MAX_NOMBRE, "%s", sala_actual);
            msgsnd(qid_ctrl, &m, sizeof(m) - sizeof(long), 0);

            *sala_actual = '\0';
            qid_sala = -1;
            puts("Has salido de la sala.");

        } else if (strcmp(linea, "/list") == 0 || strcmp(linea, "list") == 0) {
            struct mensaje m = (struct mensaje){0};
            m.mtype = 1; // control
            m.op = OP_LIST;
            m.client_qid = qid_priv;

            if (msgsnd(qid_ctrl, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd LIST");
                continue;
            }

            struct mensaje r;
            if (msgrcv(qid_priv, &r, sizeof(r) - sizeof(long), 0, 0) == -1) {
                perror("msgrcv LIST_RESP");
                continue;
            }
            if (r.op == OP_LIST_RESP) {
                printf("%s", r.texto);
                if (r.texto[0] && r.texto[strlen(r.texto)-1] != '\n') putchar('\n');
            }

        } else if (strcmp(linea, "/who") == 0 || strcmp(linea, "who") == 0) {
            if (!*sala_actual || qid_sala == -1) { puts("No estás en ninguna sala."); continue; }

            struct mensaje m = (struct mensaje){0};
            m.mtype = 1; // control
            m.op = OP_WHO;
            m.client_qid = qid_priv;
            snprintf(m.sala, MAX_NOMBRE, "%s", sala_actual);

            if (msgsnd(qid_ctrl, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd WHO");
                continue;
            }

            struct mensaje r;
            if (msgrcv(qid_priv, &r, sizeof(r) - sizeof(long), 0, 0) == -1) {
                perror("msgrcv WHO_RESP");
                continue;
            }
            if (r.op == OP_WHO_RESP) {
                printf("%s", r.texto);
                if (r.texto[0] && r.texto[strlen(r.texto)-1] != '\n') putchar('\n');
            }

        } else if (strcmp(linea, "/help") == 0 || strcmp(linea, "help") == 0) {
            print_help();

        } else {
            // Enviar mensaje a sala actual (C2S por cola de sala)
            if (qid_sala == -1 || !*sala_actual) {
                puts("No estás en ninguna sala. Usa 'join <Sala>' o '/switch <Sala>'.");
                continue;
            }
            struct mensaje m = (struct mensaje){0};
            m.mtype = MT_C2S;            // Cliente → Servidor (cola de sala)
            m.op = OP_MSG;
            snprintf(m.remitente, MAX_NOMBRE, "%s", usuario);
            snprintf(m.sala, MAX_NOMBRE, "%s", sala_actual);
            snprintf(m.texto, MAX_TEXTO, "%s", linea);

            if (msgsnd(qid_sala, &m, sizeof(m) - sizeof(long), 0) == -1) {
                perror("msgsnd MSG");
            }
        }
    }

    running = 0;
    pthread_join(rx, NULL);

    if (qid_priv != -1) { msgctl(qid_priv, IPC_RMID, NULL); qid_priv = -1; }
    if (in && in != stdin) fclose(in);

    return 0;
}

static void *hilo_receptor(void *arg) {
    (void)arg;
    while (running) {
        if (qid_priv == -1) { usleep(100000); continue; }

        struct mensaje m;
        // leer SOLO los mensajes de chat (S2C) que envía el servidor a mi cola privada
        ssize_t n = msgrcv(qid_priv, &m, sizeof(m) - sizeof(long), MT_S2C, IPC_NOWAIT);
        if (n >= 0) {
            if (strncmp(m.remitente, usuario, MAX_NOMBRE) != 0) {
                printf("\r%s: %s\n> ", m.remitente, m.texto);
                fflush(stdout);
            }
        } else if (errno != ENOMSG) {
            perror("msgrcv priv");
            usleep(100000);
        } else {
            usleep(5000);
        }
    }
    return NULL;
}

static void on_sigint(int sig) {
    (void)sig;
    running = 0;
    puts("\nSaliendo cliente");
}