/* lazyfs 0.3.0: after an un-fsynced O_DIRECT write of 512 B and ftruncate to 10 B,
   an O_DIRECT read returns 512 B while fstat says 10 (read-to-eof.patch fixes it).
   Build: gcc -O2 -o truncate_read truncate_read.c -laio; run: ./truncate_read <dir> 500 */
#define _GNU_SOURCE
#include <libaio.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
int main(int argc, char **argv) {
    char path[512]; void *buf; io_context_t ctx = 0; int bad = 0, n = atoi(argv[2]);
    posix_memalign(&buf, 4096, 4096); memset(buf, 0, 4096); memcpy(buf, "1234567890", 10);
    io_setup(8, &ctx);
    for (int i = 0; i < n; i++) {
        snprintf(path, sizeof path, "%s/f%d", argv[1], i % 16);
        int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_DIRECT, 0644);
        struct iocb cb, *cbs[1] = {&cb}; struct io_event ev;
        io_prep_pwrite(&cb, fd, buf, 512, 0);
        if (io_submit(ctx, 1, cbs) != 1 || io_getevents(ctx, 1, 1, &ev, NULL) != 1 || ev.res != 512) { printf("aio fail\n"); return 1; }
        ftruncate(fd, 10); close(fd);
        int rfd = open(path, O_RDONLY | O_DIRECT); struct stat st; fstat(rfd, &st); char *rb; posix_memalign((void**)&rb, 4096, 4096); long r = pread(rfd, rb, 4096, 0); close(rfd); if (r != 10 && !bad) printf("read %ld size %ld\n", r, (long)st.st_size); if (r != 10) bad++;
        if (st.st_size != 10) bad++;
    }
    printf("%s: %d/%d stale sizes\n", argv[1], bad, n);
    return 0;
}
