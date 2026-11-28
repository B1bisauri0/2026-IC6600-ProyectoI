/*
 * replica.c -- Tolerancia a fallos mediante replicacion y recuperacion (sec. 7.1 y 14.4).
 *
 * Implementa el punto de control periodico (dsm_checkpoint / replica_checkpoint),
 * el despacho y atencion de mensajes de replica (MSG_REPLICA_UPDATE / ACK),
 * la difusion y atencion de cambio de home (MSG_HOME_CHANGE / ACK) devolviendo
 * paginas modificadas con MSG_WRITEBACK, y la culminacion de la recuperacion
 * con MSG_RECOVER_DONE. Maneja caidas multiples detectando una segunda caida
 * durante recuperacion para evitar corrupcion de datos.
 */
#define _GNU_SOURCE
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/uio.h>
#include <unistd.h>

#include "replica.h"
#include "pager.h"
#include "directory.h"

static _Atomic int s_recovering = 0;
static pthread_mutex_t s_recover_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t s_recover_cv = PTHREAD_COND_INITIALIZER;

node_id_t select_backup_node(node_id_t home) {
    if (g_n.cfg.replication_factor < 2) return DSM_NODE_NONE;
    int n_nodes = g_n.cfg.max_nodes ? (int)g_n.cfg.max_nodes : DSM_MAX_NODES;
    for (int step = 1; step < n_nodes; step++) {
        node_id_t cand = (node_id_t)((home + step) % n_nodes);
        if (membership_status(cand) == NODE_ONLINE) return cand;
    }
    return DSM_NODE_NONE;
}

int replica_is_recovering(void) {
    return atomic_load(&s_recovering);
}

void replica_set_recovering(int active) {
    atomic_store(&s_recovering, active);
}

int replica_wait_recover_done(uint32_t timeout_ms) {
    uint64_t deadline = now_ms() + timeout_ms;
    pthread_mutex_lock(&s_recover_mu);
    while (atomic_load(&s_recovering)) {
        uint64_t now = now_ms();
        if (now >= deadline) {
            pthread_mutex_unlock(&s_recover_mu);
            return -1;
        }
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        uint64_t rem = deadline - now;
        ts.tv_sec += (time_t)(rem / 1000);
        ts.tv_nsec += (long)((rem % 1000) * 1000000);
        if (ts.tv_nsec >= 1000000000) { ts.tv_sec++; ts.tv_nsec -= 1000000000; }
        pthread_cond_timedwait(&s_recover_cv, &s_recover_mu, &ts);
    }
    pthread_mutex_unlock(&s_recover_mu);
    return 0;
}

/* ------------------------------------------------------------------------- */
/* Punto de control de TODO el cluster (sec. 14.4)                            */
/*                                                                            */
/* Fase 1: cada nodo devuelve a su home las paginas ajenas que tiene en M     */
/*         (REPLICA_UPDATE al home), asi el home queda con la version actual. */
/* Fase 2: cada home copia a su backup todas las paginas de sus tramos        */
/*         (REPLICA_UPDATE al backup).                                        */
/* El nodo que llama a dsm_checkpoint hace sus dos fases y le pide las mismas */
/* a los demas nodos con MSG_CHECKPOINT_REQ; cada uno contesta                */
/* MSG_CHECKPOINT_DONE. Antes solo se replicaban las paginas M del nodo que   */
/* llamaba (y maximo 1024), y lo que estaba en los homes nunca llegaba al     */
/* backup.                                                                    */
/* ------------------------------------------------------------------------- */
#define CK_VENTANA 64                 /* REPLICA_UPDATE en vuelo a la vez */

/* manda las paginas vs[0..n) a dst y espera todos los acks */
static int ck_enviar_lote(node_id_t dst, const vpn_t *vs, int n) {
    rpc_t *r[CK_VENTANA];
    int fallo = 0;
    for (int i = 0; i < n; i++) {
        size_t off = (size_t)vs[i] << g_n.page_shift;
        uint8_t hd[8], *q = hd;
        w32(&q, vs[i]); w32(&q, g_n.lp[vs[i]].version);
        struct iovec iov[2] = { { hd, 8 }, { g_n.sys + off, g_n.page_size } };
        r[i] = rpc_begin(vs[i], 3, BIT(dst));
        if (net_sendv(dst, MSG_REPLICA_UPDATE, MSG_F_PAYLOAD, net_new_req_id(), iov, 2) < 0) fallo = 1;
    }
    for (int i = 0; i < n; i++) {
        if (rpc_wait_end(r[i]) < 0) fallo = 1;
        free(r[i]);
    }
    return fallo ? DSM_ERR_NET : DSM_OK;
}

/* fase 1: paginas ajenas en M de este nodo -> a su home */
static int ck_fase_local(uint64_t *enviadas) {
    vpn_t lote[DSM_MAX_NODES][CK_VENTANA];
    int nl[DSM_MAX_NODES] = {0}, rc = DSM_OK;
    for (vpn_t v = 0; v < (vpn_t)g_n.n_vpages; v++) {
        pager_page_lock(v);
        local_page_t *lp = &g_n.lp[v];
        int es_m = lp->state == PG_MODIFIED && !(lp->flags & PF_ISHOME) && (lp->flags & PF_CACHED);
        pager_page_unlock(v);
        if (!es_m) continue;
        node_id_t home = alloc_home_of(v);
        if (home == DSM_NODE_NONE || home >= DSM_MAX_NODES || membership_status(home) != NODE_ONLINE) continue;
        lote[home][nl[home]++] = v;
        if (nl[home] == CK_VENTANA) {
            if (ck_enviar_lote(home, lote[home], nl[home]) != DSM_OK) rc = DSM_ERR_NET;
            *enviadas += (uint64_t)nl[home];
            nl[home] = 0;
        }
    }
    for (int d = 0; d < DSM_MAX_NODES; d++)
        if (nl[d]) {
            if (ck_enviar_lote((node_id_t)d, lote[d], nl[d]) != DSM_OK) rc = DSM_ERR_NET;
            *enviadas += (uint64_t)nl[d];
        }
    return rc;
}

/* fase 2: todas las paginas de los tramos de los que este nodo es home -> al backup */
static int ck_fase_home(uint64_t *enviadas) {
    int rc = DSM_OK;
    size_t count = alloc_extent_count();
    vpn_t lote[CK_VENTANA];
    for (size_t i = 0; i < count; i++) {
        vpn_t vstart = 0; uint32_t np = 0;
        node_id_t home = DSM_NODE_NONE, backup = DSM_NODE_NONE;
        if (alloc_get_extent(i, &vstart, &np, &home, &backup) < 0) continue;
        if (home != (node_id_t)g_n.self) continue;
        if (backup == DSM_NODE_NONE) { rc = DSM_ERR_NODE_DOWN; continue; }   /* factor 2 sin respaldo: no vale */
        if (membership_status(backup) != NODE_ONLINE) { rc = DSM_ERR_NODE_DOWN; continue; }
        int n = 0;
        for (uint32_t k = 0; k < np; k++) {
            lote[n++] = vstart + k;
            if (n == CK_VENTANA || k + 1 == np) {
                if (ck_enviar_lote(backup, lote, n) != DSM_OK) rc = DSM_ERR_NET;
                *enviadas += (uint64_t)n;
                n = 0;
            }
        }
    }
    return rc;
}

static int ck_fase(int fase, uint64_t *enviadas) {
    return fase == 1 ? ck_fase_local(enviadas) : ck_fase_home(enviadas);
}

/* respuestas pendientes de MSG_CHECKPOINT_DONE (una por nodo) */
static struct { uint64_t req; int listo, rc; } s_ck_esp[DSM_MAX_NODES];
static pthread_mutex_t s_ck_esp_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  s_ck_esp_cv = PTHREAD_COND_INITIALIZER;

void replica_handle_checkpoint_done(const msg_hdr_t *h, const uint8_t *body) {
    const uint8_t *p = body;
    int rc = h->length >= 4 ? (int)r32(&p) : DSM_ERR_NET;
    pthread_mutex_lock(&s_ck_esp_mu);
    if (h->src < DSM_MAX_NODES && s_ck_esp[h->src].req == h->req_id) {
        s_ck_esp[h->src].listo = 1;
        s_ck_esp[h->src].rc = rc;
        pthread_cond_broadcast(&s_ck_esp_cv);
    }
    pthread_mutex_unlock(&s_ck_esp_mu);
}

/* pide la fase a todos los demas nodos ONLINE y espera sus respuestas.
 * Puede tardar (es mucha memoria), asi que no tiene limite de tiempo: solo
 * se corta si el nodo se cae. Se llama con s_ck_mu tomado. */
static int ck_fase_remota(int fase) {
    node_id_t oth[DSM_MAX_NODES];
    int no = online_others(oth), rc = DSM_OK;
    pthread_mutex_lock(&s_ck_esp_mu);
    for (int k = 0; k < no; k++) {
        s_ck_esp[oth[k]].req = net_new_req_id();
        s_ck_esp[oth[k]].listo = 0;
    }
    pthread_mutex_unlock(&s_ck_esp_mu);
    for (int k = 0; k < no; k++) {
        uint8_t b[1] = { (uint8_t)fase };
        struct iovec iov = { b, 1 };
        if (net_sendv(oth[k], MSG_CHECKPOINT_REQ, 0, s_ck_esp[oth[k]].req, &iov, 1) < 0) {
            pthread_mutex_lock(&s_ck_esp_mu);
            s_ck_esp[oth[k]].listo = 1; s_ck_esp[oth[k]].rc = DSM_ERR_NET;
            pthread_mutex_unlock(&s_ck_esp_mu);
        }
    }
    pthread_mutex_lock(&s_ck_esp_mu);
    for (int k = 0; k < no; k++) {
        node_id_t n = oth[k];
        while (!s_ck_esp[n].listo) {
            if (membership_status(n) == NODE_OFFLINE) { s_ck_esp[n].listo = 1; s_ck_esp[n].rc = DSM_ERR_NODE_DOWN; break; }
            struct timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_nsec += 200 * 1000000L;
            if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
            pthread_cond_timedwait(&s_ck_esp_cv, &s_ck_esp_mu, &ts);
        }
        if (s_ck_esp[n].rc != DSM_OK) rc = s_ck_esp[n].rc;
        s_ck_esp[n].req = 0;
    }
    pthread_mutex_unlock(&s_ck_esp_mu);
    return rc;
}

static pthread_mutex_t s_ck_mu = PTHREAD_MUTEX_INITIALIZER;
static _Atomic unsigned s_caidas;     /* cuantas caidas ha visto este nodo */

/* 1 si todos los tramos tienen su home ONLINE. Si un home se cayo y todavia
 * no se reasigno, sus paginas no se copiaron en este punto de control */
static int ck_homes_vivos(void) {
    size_t count = alloc_extent_count();
    for (size_t i = 0; i < count; i++) {
        vpn_t vs = 0; uint32_t np = 0;
        node_id_t home = DSM_NODE_NONE, backup = DSM_NODE_NONE;
        if (alloc_get_extent(i, &vs, &np, &home, &backup) < 0) continue;
        if (home != DSM_NODE_NONE && home != (node_id_t)g_n.self && membership_status(home) != NODE_ONLINE) return 0;
    }
    return 1;
}

int replica_checkpoint(dsm_ctx_t *ctx) {
    (void)ctx;
    if (!g_n.ready) return DSM_ERR_NOT_INIT;
    if (g_n.cfg.replication_factor < 2) return DSM_OK;   /* sin backups no hay nada que copiar */

    pthread_mutex_lock(&s_ck_mu);
    unsigned caidas0 = atomic_load(&s_caidas);
    if (!ck_homes_vivos()) { pthread_mutex_unlock(&s_ck_mu); return DSM_ERR_NODE_DOWN; }
    uint64_t enviadas = 0;
    int rc = ck_fase(1, &enviadas);
    int r2 = ck_fase_remota(1);                          /* despues de esto los homes estan al dia */
    if (rc == DSM_OK) rc = r2;
    r2 = ck_fase(2, &enviadas);
    if (rc == DSM_OK) rc = r2;
    r2 = ck_fase_remota(2);
    if (rc == DSM_OK) rc = r2;
    /* si se cayo un nodo mientras tanto, este punto de control no vale: ese
     * nodo pudo no copiar sus paginas, aunque ya no aparezca entre los ONLINE
     * a los que se les pidio la fase (asi la app vuelve al anterior) */
    if (atomic_load(&s_caidas) != caidas0 || !ck_homes_vivos()) rc = DSM_ERR_NODE_DOWN;
    pthread_mutex_unlock(&s_ck_mu);

    if (rc == DSM_OK) STAT_INC(checkpoints);
    STAT_ADD(replica_pages_sent, enviadas);
    return rc;
}

/* otro nodo pidio una fase del punto de control. Se hace en un hilo aparte:
 * espera REPLICA_ACKs, y si se hiciera en el trabajador de red se trabaria */
typedef struct { node_id_t origen; uint64_t req; int fase; } ck_pedido_t;

static void *ck_pedido_main(void *arg) {
    ck_pedido_t *c = arg;
    uint64_t enviadas = 0;
    pthread_mutex_lock(&s_ck_mu);
    int rc = ck_fase(c->fase, &enviadas);
    pthread_mutex_unlock(&s_ck_mu);
    STAT_ADD(replica_pages_sent, enviadas);
    uint8_t b[4], *q = b;
    w32(&q, (uint32_t)rc);
    struct iovec iov = { b, 4 };
    net_sendv(c->origen, MSG_CHECKPOINT_DONE, MSG_F_RESP, c->req, &iov, 1);
    free(c);
    return NULL;
}

void replica_handle_checkpoint_req(const msg_hdr_t *h, const uint8_t *body) {
    ck_pedido_t *c = malloc(sizeof *c);
    if (!c) return;
    c->origen = h->src;
    c->req = h->req_id;
    c->fase = h->length >= 1 ? body[0] : 1;
    pthread_t t;
    if (pthread_create(&t, NULL, ck_pedido_main, c) == 0) pthread_detach(t);
    else free(c);
}

/* se llama apenas se sabe de la caida, antes que todo lo demas */
void replica_caida_vista(void) {
    atomic_fetch_add(&s_caidas, 1);   /* invalida un punto de control en curso */
}

void replica_on_node_down(node_id_t failed_node) {
    if (!g_n.ready || g_n.cfg.replication_factor < 2) return;

    /* Deteccion de segunda caida antes de finalizar recuperacion previa (sec. 7.1) */
    if (atomic_exchange(&s_recovering, 1) != 0) {
        LOG_ERR("Segunda caida detectada (nodo %u) durante recuperacion activa. "
                "Abortando recuperacion para evitar corrupcion de datos (sec. 7.1).\n", failed_node);
        atomic_store(&g_task_failed, 1);
        atomic_store(&g_task_failed_err, DSM_ERR_NODE_DOWN);
        return;
    }

    size_t count = alloc_extent_count();

    for (size_t i = 0; i < count; i++) {
        vpn_t vstart = 0;
        uint32_t np = 0;
        node_id_t home = DSM_NODE_NONE, backup = DSM_NODE_NONE;
        if (alloc_get_extent(i, &vstart, &np, &home, &backup) < 0) continue;

        /* Paso 1: Si el nodo caido era HOME de este tramo y este nodo es el BACKUP, asume como HOME */
        if (home == failed_node && backup == (node_id_t)g_n.self) {
            node_id_t new_home = (node_id_t)g_n.self;
            node_id_t new_backup = select_backup_node(new_home);

            /* Actualizar tabla de tramos local */
            alloc_update_extent_nodes(vstart, np, new_home, new_backup);

            /* Paso 3: el tramo queda como cualquier pagina home recien creada
             * (dir_page_create + pager_init_home_range): el home en M, unico con
             * copia, pero con el contenido de la replica en vez de ceros.
             * Antes quedaba en I sin dueño, y cuando el nuevo home escribia en
             * esas paginas el resultado no coincidia (prueba T12). Los demas
             * nodos descartan sus copias con HOME_CHANGE. */
            for (uint32_t pg = 0; pg < np; pg++) {
                vpn_t v = vstart + pg;
                memset(&g_n.dir[v], 0, sizeof(dir_entry_t));
                sem_init(&g_n.dir_sem[v], 0, 1);
                g_n.dir[v].state = PG_MODIFIED;
                g_n.dir[v].owner = (node_id_t)g_n.self;
                g_n.dir[v].sharers = BIT(g_n.self);
                g_n.dir[v].version = 1;
                if (g_n.transfers) g_n.transfers[v] = 0;
                pager_page_lock(v);
                g_n.lp[v].flags = PF_ISHOME | PF_DIRTY | PF_REF;
                g_n.lp[v].state = PG_MODIFIED;
                g_n.lp[v].version = 1;
                pager_page_unlock(v);
            }
            mprotect(g_n.app + ((size_t)vstart << g_n.page_shift), (size_t)np << g_n.page_shift,
                     PROT_READ | PROT_WRITE);
            STAT_ADD(pages_home, np);

            /* Paso 1: Difundir HOME_CHANGE a todos los demas nodos y esperar HOME_CHANGE_ACK */
            uint8_t b[14], *p = b;
            w32(&p, vstart); w32(&p, np); w16(&p, failed_node); w16(&p, new_home); w16(&p, new_backup);
            struct iovec iov = { b, 14 };

            node_id_t oth[DSM_MAX_NODES];
            int no = online_others(oth);
            uint16_t mask = 0;
            for (int k = 0; k < no; k++) mask |= BIT(oth[k]);

            int hc_ok = 1;
            if (mask) {
                rpc_t *r = rpc_begin(vstart, 4, mask);
                for (int k = 0; k < no; k++) {
                    net_sendv(oth[k], MSG_HOME_CHANGE, 0, net_new_req_id(), &iov, 1);
                }
                if (rpc_wait_end(r) < 0) {
                    LOG_ERR("recuperacion: timeout en HOME_CHANGE_ACK para tramo %u\n", vstart);
                    hc_ok = 0;
                }
                free(r);
            }

            /* Paso 4: Copiar el tramo al nuevo respaldo con REPLICA_UPDATE (sec. 7.1) */
            int repl_ok = 1;
            if (hc_ok && new_backup != DSM_NODE_NONE && membership_status(new_backup) == NODE_ONLINE) {
                for (uint32_t pg = 0; pg < np; pg++) {
                    vpn_t v = vstart + pg;
                    size_t off = (size_t)v << g_n.page_shift;
                    uint8_t hd[8], *q = hd;
                    w32(&q, v); w32(&q, 1);
                    struct iovec r_iov[2] = { { hd, 8 }, { g_n.sys + off, g_n.page_size } };
                    rpc_t *rr = rpc_begin(v, 3, BIT(new_backup));
                    if (net_sendv(new_backup, MSG_REPLICA_UPDATE, MSG_F_PAYLOAD, net_new_req_id(), r_iov, 2) >= 0) {
                        if (rpc_wait_end(rr) < 0 || rr->granted[new_backup] != 1) repl_ok = 0;
                    } else {
                        repl_ok = 0;
                    }
                    free(rr);
                    if (!repl_ok) break;
                }
            }

            if (hc_ok && repl_ok) {
                /* Paso 7: Enviar MSG_RECOVER_DONE a todos al culminar (sec. 7.1) */
                uint8_t rdb[6], *rdp = rdb;
                w16(&rdp, failed_node); w32(&rdp, 1);
                struct iovec rdiov = { rdb, 6 };
                for (int k = 0; k < no; k++) {
                    net_sendv(oth[k], MSG_RECOVER_DONE, 0, net_new_req_id(), &rdiov, 1);
                }
                STAT_INC(recoveries);
            }
        }
        /* Paso 5: Si este nodo era HOME y el caido era su BACKUP, asignar nuevo backup */
        else if (home == (node_id_t)g_n.self && backup == failed_node) {
            node_id_t new_backup = select_backup_node((node_id_t)g_n.self);
            alloc_update_extent_nodes(vstart, np, (node_id_t)g_n.self, new_backup);

            uint8_t b[14], *p = b;
            w32(&p, vstart); w32(&p, np); w16(&p, failed_node); w16(&p, (node_id_t)g_n.self); w16(&p, new_backup);
            struct iovec iov = { b, 14 };
            node_id_t oth[DSM_MAX_NODES];
            int no = online_others(oth);
            uint16_t mask = 0;
            for (int k = 0; k < no; k++) mask |= BIT(oth[k]);
            if (mask) {
                rpc_t *r = rpc_begin(vstart, 4, mask);
                for (int k = 0; k < no; k++) {
                    net_sendv(oth[k], MSG_HOME_CHANGE, 0, net_new_req_id(), &iov, 1);
                }
                rpc_wait_end(r);
                free(r);
            }

            if (new_backup != DSM_NODE_NONE && membership_status(new_backup) == NODE_ONLINE) {
                for (uint32_t pg = 0; pg < np; pg++) {
                    vpn_t v = vstart + pg;
                    size_t off = (size_t)v << g_n.page_shift;
                    uint8_t hd[8], *q = hd;
                    w32(&q, v); w32(&q, 1);
                    struct iovec r_iov[2] = { { hd, 8 }, { g_n.sys + off, g_n.page_size } };
                    rpc_t *rr = rpc_begin(v, 3, BIT(new_backup));
                    if (net_sendv(new_backup, MSG_REPLICA_UPDATE, MSG_F_PAYLOAD, net_new_req_id(), r_iov, 2) >= 0) {
                        rpc_wait_end(rr);
                    }
                    free(rr);
                }
            }
        }
    }

    atomic_store(&s_recovering, 0);
    pthread_mutex_lock(&s_recover_mu);
    pthread_cond_broadcast(&s_recover_cv);
    pthread_mutex_unlock(&s_recover_mu);
}

void replica_handle_update(const msg_hdr_t *h, const uint8_t *body) {
    if (h->length >= 8 + g_n.page_size) {
        const uint8_t *p = body;
        uint32_t vpn = r32(&p);
        uint32_t ver = r32(&p);
        size_t off = (size_t)vpn << g_n.page_shift;
        if (vpn >= g_n.n_vpages) return;
        /* si este nodo es el backup del tramo, el marco guarda la replica y no se libera */
        if (alloc_backup_of(vpn) == (node_id_t)g_n.self) pager_mark_replica(vpn);
        memcpy(g_n.sys + off, p, g_n.page_size);
        uint8_t b[8], *q = b;
        w32(&q, vpn); w32(&q, ver);
        struct iovec iov = { b, 8 };
        net_sendv(h->src, MSG_REPLICA_ACK, MSG_F_RESP, h->req_id, &iov, 1);
    }
}

void replica_handle_ack(const msg_hdr_t *h, const uint8_t *body) {
    if (h->length >= 8) {
        const uint8_t *p = body;
        uint32_t vpn = r32(&p);
        uint32_t ver = r32(&p);
        rpc_reply(vpn, 3, h->src, ver);
    }
}

void replica_handle_home_change(const msg_hdr_t *h, const uint8_t *body) {
    if (h->length >= 14) {
        const uint8_t *p = body;
        vpn_t vstart = r32(&p);
        uint32_t np = r32(&p);
        (void)r16(&p);
        node_id_t new_h = r16(&p);
        node_id_t new_bk = r16(&p);

        alloc_update_extent_nodes(vstart, np, new_h, new_bk);

        /* Paso 2: Si las tiene en M, las envia a B con WRITEBACK; si en S, las descarta */
        for (uint32_t i = 0; i < np; i++) {
            vpn_t v = vstart + i;
            pager_page_lock(v);
            local_page_t *lp = &g_n.lp[v];
            if (lp->flags & PF_CACHED) {
                size_t off = (size_t)v << g_n.page_shift;
                if (lp->state == PG_MODIFIED) {
                    uint8_t hd[8], *q = hd;
                    w32(&q, v); w32(&q, lp->version);
                    struct iovec wb_iov[2] = { { hd, 8 }, { g_n.sys + off, g_n.page_size } };
                    net_sendv(new_h, MSG_WRITEBACK, MSG_F_PAYLOAD, net_new_req_id(), wb_iov, 2);
                }
                mprotect(g_n.app + off, g_n.page_size, PROT_NONE);
                lp->state = PG_INVALID;
                lp->flags &= (uint8_t)~(PF_CACHED | PF_REF | PF_DIRTY);
            }
            pager_page_unlock(v);
        }

        uint8_t b[4], *q = b;
        w32(&q, vstart);
        struct iovec iov = { b, 4 };
        net_sendv(h->src, MSG_HOME_CHANGE_ACK, MSG_F_RESP, h->req_id, &iov, 1);
    }
}

void replica_handle_home_change_ack(const msg_hdr_t *h, const uint8_t *body) {
    if (h->length >= 4) {
        const uint8_t *p = body;
        uint32_t vstart = r32(&p);
        rpc_reply(vstart, 4, h->src, 0);
    }
}

void replica_handle_recover_done(const msg_hdr_t *h, const uint8_t *body) {
    (void)h;
    if (h->length >= 6) {
        const uint8_t *p = body;
        node_id_t failed_node = r16(&p);
        uint32_t epoch = r32(&p);
        (void)failed_node; (void)epoch;
        atomic_store(&s_recovering, 0);
        pthread_mutex_lock(&s_recover_mu);
        pthread_cond_broadcast(&s_recover_cv);
        pthread_mutex_unlock(&s_recover_mu);
        fprintf(stderr, "[dsm %d] MSG_RECOVER_DONE recibido: nodo caido %u, epoca %u\n",
                g_n.self, failed_node, epoch);
    }
}
