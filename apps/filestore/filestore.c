/* filestore.c - almacén de archivos grandes en la memoria DSM (sec. 14.2).
 *
 * Se corre con dsm_run (la ruta del archivo es relativa a donde corre dsm_node):
 *   dsm_run apps/filestore/filestore.so put    <archivo> <nombre> [--stripe MiB]
 *   dsm_run apps/filestore/filestore.so verify <nombre>
 *   dsm_run --all apps/filestore/filestore.so verify <nombre>   (en todos a la vez)
 *   dsm_run apps/filestore/filestore.so get    <nombre> <salida>
 *   dsm_run apps/filestore/filestore.so ls
 *   dsm_run apps/filestore/filestore.so rm     <nombre>
 *
 * put copia el archivo al DSM de a 1 MiB con memcpy (el archivo puede ser más
 * grande que la memoria de un nodo: dsm_malloc lo reparte entre varios homes)
 * y calcula el SHA-256 mientras lo lee. Al terminar llama a dsm_checkpoint,
 * así con replication_factor=2 el archivo sobrevive si se apaga un nodo.
 * verify vuelve a calcular el SHA-256 leyendo directo de la memoria DSM.
 *
 * Cada archivo tiene un encabezado en su propia página, publicado como
 * "fs:<nombre>", con el tamaño, el SHA-256 original y el puntero a los datos
 * (las direcciones DSM son iguales en todos los nodos). Además hay una página
 * "fs_dir" con la lista de nombres, protegida con el lock 900.
 *
 * SHA-256: implementación de dominio público de Brad Conte (sha256.c/.h,
 * https://github.com/B-Con/crypto-algorithms), sin cambios.
 */
#include "dsm.h"
#include "sha256.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define FS_MAGIC  0x46535452u          /* "FSTR" */
#define DIR_MAGIC 0x46534452u          /* "FSDR" */
#define NOMBRE_MAX 48
#define MAX_ARCH  60
#define BLOQUE    (1u << 20)           /* se copia de a 1 MiB */
#define LOCK_DIR  900

typedef struct {
    uint32_t magic;
    uint32_t listo;                    /* 1 cuando put terminó de copiar */
    uint64_t size;
    uint8_t  sha[32];                  /* SHA-256 del archivo original */
    char    *data;                     /* puntero DSM a los datos */
    char     nombre[NOMBRE_MAX];
} fs_hdr_t;

typedef struct {
    uint32_t magic;
    uint32_t n;
    char     nombres[MAX_ARCH][NOMBRE_MAX];
} fs_dir_t;

static double ahora(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

static void hex(const uint8_t *h, char *out) {
    for (int i = 0; i < 32; i++) sprintf(out + 2 * i, "%02x", h[i]);
}

static double mib(uint64_t b) { return (double)b / (1024.0 * 1024.0); }

/* la lista de nombres; si no existe la crea (llamar con LOCK_DIR tomado) */
static fs_dir_t *directorio(dsm_ctx_t *ctx, int crear) {
    fs_dir_t *d = dsm_lookup(ctx, "fs_dir");
    if (d || !crear) return d;
    d = dsm_malloc(ctx, dsm_page_size(ctx) > sizeof *d ? dsm_page_size(ctx) : sizeof *d);
    if (!d) return NULL;
    memset(d, 0, sizeof *d);
    d->magic = DIR_MAGIC;
    if (dsm_publish(ctx, "fs_dir", d) != DSM_OK) { dsm_free(ctx, d); return dsm_lookup(ctx, "fs_dir"); }
    return d;
}

static fs_hdr_t *buscar(dsm_ctx_t *ctx, const char *nombre) {
    char clave[DSM_NAME_MAX];
    snprintf(clave, sizeof clave, "fs:%s", nombre);
    fs_hdr_t *h = dsm_lookup(ctx, clave);
    if (h && h->magic != FS_MAGIC) return NULL;
    return h;
}

/* ---------------- put ---------------- */

static int cmd_put(dsm_ctx_t *ctx, const char *ruta, const char *nombre, size_t stripe) {
    if (strlen(nombre) >= NOMBRE_MAX - 3) { dsm_printf(ctx, "nombre muy largo (máx %d)\n", NOMBRE_MAX - 4); return 2; }
    if (buscar(ctx, nombre)) { dsm_printf(ctx, "ya existe un archivo '%s' (usar rm primero)\n", nombre); return 1; }

    FILE *f = fopen(ruta, "rb");
    if (!f) { dsm_printf(ctx, "no se pudo abrir %s (la ruta es relativa a donde corre dsm_node)\n", ruta); return 1; }
    fseek(f, 0, SEEK_END);
    long largo = ftell(f);
    fseek(f, 0, SEEK_SET);
    if (largo <= 0) { dsm_printf(ctx, "%s está vacío\n", ruta); fclose(f); return 1; }
    uint64_t size = (uint64_t)largo;

    double t0 = ahora();
    char *data = stripe ? dsm_malloc_striped(ctx, size, stripe) : dsm_malloc(ctx, size);
    fs_hdr_t *h = dsm_malloc(ctx, dsm_page_size(ctx));
    if (!data || !h) {
        dsm_printf(ctx, "dsm_malloc de %.1f MiB: %s\n", mib(size), dsm_strerror(dsm_errno()));
        if (data) dsm_free(ctx, data);
        if (h) dsm_free(ctx, h);
        fclose(f);
        return 1;
    }

    /* copiar de a 1 MiB: leer a un búfer local y memcpy al DSM */
    char *buf = malloc(BLOQUE);
    SHA256_CTX sc;
    sha256_init(&sc);
    uint64_t hecho = 0, siguiente_aviso = 0;
    while (hecho < size) {
        size_t n = fread(buf, 1, BLOQUE, f);
        if (n == 0) break;
        sha256_update(&sc, (const BYTE *)buf, n);
        memcpy(data + hecho, buf, n);
        hecho += n;
        if (hecho >= siguiente_aviso) {
            dsm_printf(ctx, "put: %.0f / %.0f MiB\n", mib(hecho), mib(size));
            siguiente_aviso += 64ull << 20;
        }
    }
    free(buf);
    fclose(f);
    if (hecho != size) {
        dsm_printf(ctx, "se leyeron %llu de %llu bytes\n", (unsigned long long)hecho, (unsigned long long)size);
        dsm_free(ctx, data); dsm_free(ctx, h);
        return 1;
    }

    memset(h, 0, sizeof *h);
    h->magic = FS_MAGIC;
    h->size = size;
    h->data = data;
    sha256_final(&sc, h->sha);
    snprintf(h->nombre, sizeof h->nombre, "%s", nombre);
    h->listo = 1;

    char clave[DSM_NAME_MAX];
    snprintf(clave, sizeof clave, "fs:%s", nombre);
    int rc = dsm_publish(ctx, clave, h);
    if (rc != DSM_OK) {
        dsm_printf(ctx, "dsm_publish: %s\n", dsm_strerror((dsm_status_t)rc));
        dsm_free(ctx, data); dsm_free(ctx, h);
        return 1;
    }

    dsm_lock(ctx, LOCK_DIR);
    fs_dir_t *d = directorio(ctx, 1);
    if (d && d->n < MAX_ARCH) snprintf(d->nombres[d->n++], NOMBRE_MAX, "%s", nombre);
    dsm_unlock(ctx, LOCK_DIR);

    /* punto de control: con replication_factor=2 deja la réplica al día */
    rc = dsm_checkpoint(ctx);
    if (rc != DSM_OK) dsm_printf(ctx, "aviso: dsm_checkpoint: %s\n", dsm_strerror((dsm_status_t)rc));

    double t = ahora() - t0;
    char s[65];
    hex(h->sha, s);
    dsm_printf(ctx, "put %s -> '%s': %.1f MiB en %.2f s (%.1f MiB/s)\n", ruta, nombre, mib(size), t,
               t > 0 ? mib(size) / t : 0);
    dsm_printf(ctx, "sha256 %s\n", s);
    return 0;
}

/* ---------------- verify ---------------- */

static int cmd_verify(dsm_ctx_t *ctx, const char *nombre) {
    fs_hdr_t *h = buscar(ctx, nombre);
    if (!h || !h->listo) { dsm_printf(ctx, "no existe el archivo '%s'\n", nombre); return 1; }

    double t0 = ahora();
    SHA256_CTX sc;
    sha256_init(&sc);
    uint64_t size = h->size;
    for (uint64_t off = 0; off < size; off += BLOQUE) {   /* leyendo directo del DSM */
        size_t n = size - off < BLOQUE ? (size_t)(size - off) : BLOQUE;
        sha256_update(&sc, (const BYTE *)h->data + off, n);
    }
    uint8_t calc[32];
    sha256_final(&sc, calc);
    double t = ahora() - t0;

    char a[65], b[65];
    hex(calc, a);
    hex(h->sha, b);
    int ok = memcmp(calc, h->sha, 32) == 0;
    dsm_printf(ctx, "verify '%s': %.1f MiB en %.2f s (%.1f MiB/s)\n", nombre, mib(size), t, t > 0 ? mib(size) / t : 0);
    dsm_printf(ctx, "sha256 %s %s\n", a, ok ? "OK (igual al original)" : "FALLA");
    if (!ok) dsm_printf(ctx, "original %s\n", b);
    return ok ? 0 : 1;
}

/* ---------------- get ---------------- */

static int cmd_get(dsm_ctx_t *ctx, const char *nombre, const char *salida) {
    fs_hdr_t *h = buscar(ctx, nombre);
    if (!h || !h->listo) { dsm_printf(ctx, "no existe el archivo '%s'\n", nombre); return 1; }
    FILE *f = fopen(salida, "wb");
    if (!f) { dsm_printf(ctx, "no se pudo crear %s\n", salida); return 1; }

    double t0 = ahora();
    char *buf = malloc(BLOQUE);
    SHA256_CTX sc;
    sha256_init(&sc);
    uint64_t size = h->size;
    int err = 0;
    for (uint64_t off = 0; off < size && !err; off += BLOQUE) {
        size_t n = size - off < BLOQUE ? (size_t)(size - off) : BLOQUE;
        memcpy(buf, h->data + off, n);              /* del DSM a un búfer local */
        sha256_update(&sc, (const BYTE *)buf, n);
        if (fwrite(buf, 1, n, f) != n) err = 1;
    }
    free(buf);
    if (fclose(f) != 0) err = 1;
    if (err) { dsm_printf(ctx, "error escribiendo %s\n", salida); return 1; }

    uint8_t calc[32];
    sha256_final(&sc, calc);
    double t = ahora() - t0;
    char a[65];
    hex(calc, a);
    int ok = memcmp(calc, h->sha, 32) == 0;
    dsm_printf(ctx, "get '%s' -> %s: %.1f MiB en %.2f s\n", nombre, salida, mib(size), t);
    dsm_printf(ctx, "sha256 %s %s\n", a, ok ? "OK (igual al original)" : "FALLA");
    return ok ? 0 : 1;
}

/* ---------------- ls y rm ---------------- */

static int cmd_ls(dsm_ctx_t *ctx) {
    dsm_lock(ctx, LOCK_DIR);
    fs_dir_t *d = directorio(ctx, 0);
    int n = 0;
    if (d) {
        for (uint32_t i = 0; i < d->n; i++) {
            fs_hdr_t *h = buscar(ctx, d->nombres[i]);
            if (!h) continue;
            char s[65];
            hex(h->sha, s);
            dsm_printf(ctx, "%-24s %10.1f MiB  sha256 %.16s...\n", d->nombres[i], mib(h->size), s);
            n++;
        }
    }
    dsm_unlock(ctx, LOCK_DIR);
    dsm_printf(ctx, "%d archivo(s)\n", n);
    return 0;
}

static int cmd_rm(dsm_ctx_t *ctx, const char *nombre) {
    fs_hdr_t *h = buscar(ctx, nombre);
    if (!h) { dsm_printf(ctx, "no existe el archivo '%s'\n", nombre); return 1; }
    uint64_t size = h->size;
    dsm_free(ctx, h->data);
    dsm_free(ctx, h);                                /* también quita el nombre publicado */

    dsm_lock(ctx, LOCK_DIR);
    fs_dir_t *d = directorio(ctx, 0);
    if (d)
        for (uint32_t i = 0; i < d->n; i++)
            if (!strcmp(d->nombres[i], nombre)) {
                memmove(d->nombres[i], d->nombres[i + 1], (size_t)(d->n - i - 1) * NOMBRE_MAX);
                d->n--;
                break;
            }
    dsm_unlock(ctx, LOCK_DIR);
    dsm_printf(ctx, "rm '%s': %.1f MiB liberados\n", nombre, mib(size));
    return 0;
}

/* ---------------- entrada ---------------- */

int dsm_app_main(dsm_ctx_t *ctx, int argc, char **argv) {
    const char *uso = "uso: filestore put <archivo> <nombre> [--stripe MiB] | verify <nombre> | "
                      "get <nombre> <salida> | ls | rm <nombre>\n";
    if (argc < 2) { dsm_printf(ctx, "%s", uso); return 2; }
    const char *c = argv[1];
    if (!strcmp(c, "put") && argc >= 4) {
        size_t stripe = 0;
        for (int i = 4; i + 1 < argc; i++)
            if (!strcmp(argv[i], "--stripe")) stripe = (size_t)strtoull(argv[i + 1], NULL, 10) << 20;
        return cmd_put(ctx, argv[2], argv[3], stripe);
    }
    if (!strcmp(c, "verify") && argc >= 3) return cmd_verify(ctx, argv[2]);
    if (!strcmp(c, "get") && argc >= 4)    return cmd_get(ctx, argv[2], argv[3]);
    if (!strcmp(c, "ls"))                  return cmd_ls(ctx);
    if (!strcmp(c, "rm") && argc >= 3)     return cmd_rm(ctx, argv[2]);
    dsm_printf(ctx, "%s", uso);
    return 2;
}
