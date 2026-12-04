/* dsm_query - consulta a un nodo local.
 * Uso: ./dsm_query [--port P] [--html ARCHIVO] CONSULTA [argumentos]
 *      ./dsm_query nodes              (nodo en el puerto 27002 por defecto)
 *      ./dsm_query --port 27012 nodes (el nodo 1 en pruebas locales)
 *      ./dsm_query pages              (tabla de páginas de todo el sistema)
 *      ./dsm_query pages 1            (solo las páginas cuyo home es el nodo 1)
 *      ./dsm_query stats              (estadísticas por nodo y total)
 *      ./dsm_query allocs             (asignaciones y orden de sus páginas)
 *      ./dsm_query --html tabla.html pages   (lo mismo, en un archivo HTML)
 */
#include <arpa/inet.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char **argv) {
    int port = 27702, i = 1;
    const char *html = NULL;
    for (; i + 1 < argc; i += 2) {
        if (!strcmp(argv[i], "--port")) port = atoi(argv[i + 1]);
        else if (!strcmp(argv[i], "--html")) html = argv[i + 1];
        else break;
    }
    if (i >= argc) {
        fprintf(stderr, "Uso: %s [--port P] [--html ARCHIVO] nodes|pages [N]|stats [N]|allocs|help\n", argv[0]);
        return 2;
    }

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons((uint16_t)port) };
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        fprintf(stderr, "No hay un dsm_node escuchando en el puerto %d\n", port);
        return 1;
    }

    char line[512] = "";
    for (; i < argc; i++) {
        strncat(line, argv[i], sizeof line - strlen(line) - 2);
        if (i + 1 < argc) strcat(line, " ");
    }
    strcat(line, "\n");
    if (write(fd, line, strlen(line)) < 0) return 1;

    FILE *out = stdout;
    if (html) {
        out = fopen(html, "w");
        if (!out) { perror(html); return 1; }
        /* la misma salida de texto dentro de una página, sin servidor web (P9) */
        fprintf(out, "<!doctype html>\n<html lang=\"es\"><head><meta charset=\"utf-8\">"
                     "<title>DSM: %s</title><style>body{font-family:sans-serif;margin:2em}"
                     "pre{background:#f4f6f8;padding:1em;border:1px solid #c9d1d9;overflow-x:auto}"
                     "</style></head><body><h1>Consulta DSM: %s</h1><pre>", line, line);
    }
    char buf[4096];
    ssize_t n;
    while ((n = read(fd, buf, sizeof buf)) > 0) {
        if (!html) { fwrite(buf, 1, (size_t)n, out); continue; }
        for (ssize_t k = 0; k < n; k++) {      /* escapar < > & */
            char c = buf[k];
            if (c == '<') fputs("&lt;", out); else if (c == '>') fputs("&gt;", out);
            else if (c == '&') fputs("&amp;", out); else fputc(c, out);
        }
    }
    close(fd);
    if (html) {
        fprintf(out, "</pre></body></html>\n");
        fclose(out);
        printf("escrito %s\n", html);
    }
    return 0;
}
