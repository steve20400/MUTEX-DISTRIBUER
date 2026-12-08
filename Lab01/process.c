#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <poll.h>

#define MAX_N 64
#define BASE_PORT 9000  // LE PROCESSUS i va ecoter sur le port 9000+ i

#define MSG_REQ 0 
#define MSG_ACK 1
#define MSG_REL 2


//ouvrir une "porte d'entree" sur le port 9000 + pid pour que les autres processus puissent se connecter a toi.


int creer_serveur(int port) {
    // 1. Creer le socket TCP
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); exit(1); }

    // 2. Permettre de reutiliser le port immediatement apres un test
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    // 3. Configurer l'adresse (IPv4, n'importe quelle interface, ton port)
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    // 4. Attacher le socket au port et commencer a ecouter
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); exit(1);
    }
    if (listen(fd, MAX_N) < 0) {
        perror("listen"); exit(1);
    }

    return fd;
}

//se connecter au port 9000 + j d'un autre processus j

//Comme les N processus demarrent en meme temps, l'autre n'a peut-etre pas encore fini son listen(). Donc on fait une boucle while qui reessaie toutes les 10 ms jusqu'a reussir.

int connecter_a(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); exit(1); }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    // Reessayer tant que l'autre processus n'est pas pret
    while (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        usleep(10000); // 10 millisecondes
    }

    return fd;
}

// ce qui va voyager sur le reseau 
typedef struct{
     int type;
     int lc;
     int pid_src;
} Message;


//maintenant  losque  un req entre dans la file il est de la forme: on ne precise plsu req dans la listte des attribut paceque toute les element ici se sont de req
typedef struct{
    int lc;
    int pid;
} QueueEntry;

int pid; 
int N;
int lc = 0;
int send_fd[MAX_N];
int recv_fd[MAX_N];

QueueEntry queue[1024];
int  queue_len = 0; // nombre de message actuellement dedan
int  last_ack[MAX_N];
int rel_count[MAX_N];


/*POUR AJOUTER REQ DAN LA QUEUE ET LA TRIER( car quand on ajoute)
 on ajoute   une demande  on la met a la queue avat  de trier le tableau pa lc et pi*/

 void ajouter_req(int req_lc, int req_pid){
    int  i  = queue_len - 1 ;
    while (i >= 0 && (queue[i].lc > req_lc || (queue[i].lc == req_lc && queue[i].pid > req_pid))){
        queue[i + 1] = queue[i];
        i--;
    }
    queue[i + 1].lc = req_lc;
    queue[i + 1].pid  =req_pid;
    queue_len++;
}

//envoyere un message a un seul  PROCESSUS

void envoyer_a(int dest , int type, int msg_lc){
    Message msg;
    msg.type = type;
    msg.lc = msg_lc;
    msg.pid_src = pid;
    send(send_fd[dest], &msg, sizeof(Message),0);
}

// maintenna tpour envoyer un message a tout le processus
void diffuser(int type, int msg_lc) {
    for (int j = 0; j < N; j++) {
        if (j == pid) continue;
        envoyer_a(j, type, msg_lc);
    }
}

//supprimer  une demade de la file
void supprimer_req(int msg_pid) {
    for (int i = 0; i < queue_len; i++) {
        if (queue[i].pid == msg_pid) {
            for (int k = i; k < queue_len - 1; k++) {
                queue[k] = queue[k + 1]; // Copie toute la structure (lc et pid)
            }
            queue_len--;
            break;
        }
    }
}

//le traitement de la reception de mesasge
void traiter_message(Message msg){
     if(msg.lc > lc){
        lc  = msg.lc;
     }
     lc++;

     if (msg.type == MSG_REQ){
        ajouter_req(msg.lc , msg.pid_src);
        lc++;
        envoyer_a(msg.pid_src, MSG_ACK, lc);

     }
     else if (msg.type == MSG_ACK){
        if(msg.lc > last_ack[msg.pid_src]){
            last_ack[msg.pid_src] = msg.lc;
        }
     }
     else if(msg.type == MSG_REL){
         supprimer_req(msg.pid_src);
         rel_count[msg.pid_src]++;
     }
}



int a_le_verrou(int mon_req_lc) {
    if (queue_len == 0 || queue[0].pid != pid) {
        return 0; // Pas en tête de file
    }
    for (int j = 0; j < N; j++) {
        if (j == pid) continue;
        if (last_ack[j] <= mon_req_lc) {
            return 0; // Il manque encore un ACK de j
        }
    }
    return 1; // Les 2 conditions sont vraies !
}



void ecouter_reseau(int timeout_ms) {
    struct pollfd pfds[MAX_N];
    for (int k = 0; k < N - 1; k++) {
        pfds[k].fd = recv_fd[k];
        pfds[k].events = POLLIN;
    }

    int ret = poll(pfds, N - 1, timeout_ms);
    if (ret > 0) {
        for (int k = 0; k < N - 1; k++) {
            if (pfds[k].revents & POLLIN) {
                Message msg;
                ssize_t n = recv(pfds[k].fd, &msg, sizeof(Message), MSG_WAITALL);
                if (n == sizeof(Message)) {
                    traiter_message(msg);
                }
            }
        }
    }
}


int main(int argc, char **argv) {
    // Phase 1 : Lire pid, ouvrir le fichier et lire N
    if (argc != 3) return 1;
    pid = atoi(argv[1]);

    FILE *f = fopen(argv[2], "r");
    if (!f) { perror("fopen"); return 1; }
    fscanf(f, "%d", &N);

    // Phase 2 : Connecter les N processus entre eux
    int listen_fd = creer_serveur(BASE_PORT + pid);

    for (int j = 0; j < N; j++) {
        if (j == pid) continue;
        send_fd[j] = connecter_a(BASE_PORT + j);
    }
    for (int k = 0; k < N - 1; k++) {
        recv_fd[k] = accept(listen_fd, NULL, NULL);
    }

    // Phase 3 : Lire et exécuter les instructions du fichier
    int total_locks = 0;
    char ligne[256], action[16];
    int p, val;

    while (fgets(ligne, sizeof(ligne), f)) {
        if (sscanf(ligne, "%d %s %d", &p, action, &val) != 3) continue;

        if (strcmp(action, "Lock") == 0) {
            total_locks++;
            if (p == pid) {
                // 1. Demander le verrou
                lc++;
                int mon_req_lc = lc;
                ajouter_req(mon_req_lc, pid);
                diffuser(MSG_REQ, mon_req_lc);

                // 2. Attendre d'avoir le verrou
                while (!a_le_verrou(mon_req_lc)) {
                    ecouter_reseau(10);
                }

                // 3. Section critique
                char cmd[64];
                snprintf(cmd, sizeof(cmd), "./critical %d %d", pid, val);
                system(cmd);

                // 4. Libérer le verrou
                supprimer_req(pid);
                lc++;
                diffuser(MSG_REL, lc);
                rel_count[pid]++;
            }
        }
        else if (strcmp(action, "Wait") == 0 && p == pid) {
            int cible = rel_count[val] + 1;
            while (rel_count[val] < cible) {
                ecouter_reseau(10);
            }
        }
    }
    fclose(f);

    // Phase 4 : Rester en vie jusqu'à ce que tout le monde ait fini
    while (1) {
        int total_rel = 0;
        for (int j = 0; j < N; j++) total_rel += rel_count[j];
        if (total_rel >= total_locks) break;
        ecouter_reseau(10);
    }

    for (int j = 0; j < N; j++) {
        if (j != pid) close(send_fd[j]);
    }
    for (int k = 0; k < N - 1; k++) {
        close(recv_fd[k]);
    }
    close(listen_fd);

    return 0;
}