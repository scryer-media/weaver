// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// What the storage under a folder answers to the calls Weaver's delivery uses:
// renameat2 with RENAME_NOREPLACE onto an existing and a new name, and link().
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
static void mk(const char *d, const char *n, const char *t) { char p[512]; snprintf(p, sizeof p, "%s/%s", d, n); int f = open(p, O_CREAT|O_TRUNC|O_WRONLY, 0600); write(f, t, strlen(t)); close(f); }
static void show(const char *d, const char *n) { char p[512], b[16] = {0}; snprintf(p, sizeof p, "%s/%s", d, n); int f = open(p, O_RDONLY); if (f < 0) { printf("  %s: missing (%s)\n", n, strerror(errno)); return; } read(f, b, 15); close(f); printf("  %s: present \"%s\"\n", n, b); }
int main(int argc, char **argv) {
  const char *d = argv[1]; char a[512], b[512], c[512], dd[512];
  snprintf(a, 512, "%s/a", d); snprintf(b, 512, "%s/b", d); snprintf(c, 512, "%s/c", d); snprintf(dd, 512, "%s/d", d);
  unlink(a); unlink(b); unlink(c); unlink(dd);
  mk(d, "a", "content-a"); mk(d, "b", "content-b");
  long r = syscall(SYS_renameat2, AT_FDCWD, a, AT_FDCWD, b, 1);
  printf("renameat2(a, b, NOREPLACE) = %ld errno=%d %s\n", r, r ? errno : 0, r ? strerror(errno) : "ok"); show(d, "a"); show(d, "b");
  r = syscall(SYS_renameat2, AT_FDCWD, a, AT_FDCWD, c, 1);
  printf("renameat2(a, c, NOREPLACE) = %ld errno=%d %s\n", r, r ? errno : 0, r ? strerror(errno) : "ok"); show(d, "a"); show(d, "c");
  r = link(c, dd);
  printf("link(c, d) = %ld errno=%d %s\n", r, r ? errno : 0, r ? strerror(errno) : "ok"); show(d, "d");
  struct stat s1, s2; if (!stat(c, &s1) && !stat(dd, &s2)) printf("  inode c=%llu d=%llu nlink c=%u\n", (unsigned long long)s1.st_ino, (unsigned long long)s2.st_ino, (unsigned)s1.st_nlink);
  unlink(b); unlink(c); unlink(dd); unlink(a);
  return 0;
}
