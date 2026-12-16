/* FUSE (kernel 7.0): an AIO O_DIRECT|O_DSYNC overwrite inside the file size reaches
   the FUSE daemon with no FSYNC, so lazyfs loses it on clear-cache; a sync pwrite with
   O_DSYNC or an explicit fdatasync is synced. Scylla commitlog segments take that
   path unless commitlog_use_o_dsync is false. Build: gcc -O2 -o o dsync_overwrite.c -laio */
#define _GNU_SOURCE
#include <libaio.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
/* Overwrite 4K inside an existing, synced 64K file through O_DIRECT|O_DSYNC.
   argv[1]=path, argv[2]: "aio" or "sync", argv[3]: "dsync" or "fdatasync" */
int main(int argc, char **argv) {
    void *buf; posix_memalign(&buf, 4096, 65536);
    memset(buf, 'z', 65536);
    int fd = open(argv[1], O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (write(fd, buf, 65536) != 65536 || fsync(fd)) return 1;
    close(fd);
    int dsync = !strcmp(argv[3], "dsync");
    fd = open(argv[1], O_WRONLY | O_DIRECT | (dsync ? O_DSYNC : 0));
    memset(buf, 'W', 4096);
    if (!strcmp(argv[2], "aio")) {
        io_context_t ctx = 0; io_setup(1, &ctx);
        struct iocb cb, *cbs[1] = {&cb}; struct io_event ev;
        io_prep_pwrite(&cb, fd, buf, 4096, 8192);
        if (io_submit(ctx, 1, cbs) != 1 || io_getevents(ctx, 1, 1, &ev, NULL) != 1 || ev.res != 4096) return 2;
    } else if (pwrite(fd, buf, 4096, 8192) != 4096) return 2;
    if (!dsync && fdatasync(fd)) return 3;
    close(fd);
    return 0;
}
