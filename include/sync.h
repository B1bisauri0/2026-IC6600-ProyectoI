/* sync.h - locks y barreras distribuidos (sección 9.3 del documento).
 * dsm.c los envuelve como dsm_lock, dsm_unlock y dsm_barrier. */
#ifndef DSM_SYNC_H
#define DSM_SYNC_H

#include "config.h"

int sync_start(const dsm_config_t *cfg, node_id_t self);

/* Devuelven 0, -4 (DSM_ERR_NODE_DOWN) o -5 (DSM_ERR_INVAL).
 * El gestor de un lock es lock_id % n_peers; el coordinador de una barrera,
 * barrier_id % n_peers. */
int sync_lock(int lock_id);
int sync_unlock(int lock_id);
int sync_barrier(int barrier_id, int n);

/* membership.c avisa que se cayó un nodo: libera sus locks y suelta las
 * barreras que lo estaban esperando (con DSM_ERR_NODE_DOWN) */
void sync_on_node_down(node_id_t id);

/* task.c, al arrancar una app: olvida la caída anterior para las barreras nuevas */
void sync_reset_caida(void);

#endif
