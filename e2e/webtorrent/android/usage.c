// SPDX-License-Identifier: GPL-3.0-or-later
// Each endpoint reads its own Linux scheduler counters. Refuse an idle
// sample if the two snapshots cover different sets of workers.
#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <time.h>

struct workers {
  int tids[128];
  size_t count;
  long long wakeups;
};

static int compare_tid(const void *a, const void *b) {
  return *(const int *)a - *(const int *)b;
}

static struct workers workers(void) {
  struct workers result = {0};
  DIR *tasks = opendir("/proc/self/task");
  if (!tasks)
    abort();
  for (struct dirent *entry; (entry = readdir(tasks));) {
    int tid = atoi(entry->d_name);
    if (!tid)
      continue;
    if (result.count == 128)
      abort();
    result.tids[result.count++] = tid;
    char path[64], line[256];
    snprintf(path, sizeof(path), "/proc/self/task/%d/sched", tid);
    FILE *file = fopen(path, "r");
    if (!file)
      abort();
    long long count = -1;
    while (fgets(line, sizeof(line), file))
      if (sscanf(line, "nr_wakeups : %lld", &count) == 1)
        break;
    fclose(file);
    if (count < 0)
      abort();
    result.wakeups += count;
  }
  closedir(tasks);
  if (!result.count)
    abort();
  qsort(result.tids, result.count, sizeof(int), compare_tid);
  return result;
}

static struct rusage base;
static struct workers initial;
static double start;
static double seconds(void) {
  struct timespec time;
  if (clock_gettime(CLOCK_MONOTONIC, &time))
    abort();
  return time.tv_sec + time.tv_nsec * 1e-9;
}

static double cpu(struct rusage *r) {
  return r->ru_utime.tv_sec + r->ru_stime.tv_sec +
         (r->ru_utime.tv_usec + r->ru_stime.tv_usec) * 1e-6;
}

void begin_sample(int idle) {
  if (idle)
    initial = workers();
  if (getrusage(RUSAGE_SELF, &base))
    abort();
  start = seconds();
}

void end_sample(int reference) {
  struct rusage r;
  double elapsed = seconds() - start;
  if (getrusage(RUSAGE_SELF, &r))
    abort();
  char idle[128] = "";
  if (initial.count) {
    struct workers final = workers();
    if (memcmp(initial.tids, final.tids, sizeof(final.tids)))
      abort();
    long long wakes = final.wakeups - initial.wakeups;
    if (wakes <= 0)
      abort();
    snprintf(idle, sizeof(idle), " threads=%zu idle_wakeups=%lld",
             initial.count, wakes);
  }
  fprintf(
      stderr,
      "%s seconds=%.6f cpu=%.6f voluntary=%ld involuntary=%ld rssKiB=%ld%s\n",
      reference ? "libtorrent" : "weaver", elapsed, cpu(&r) - cpu(&base),
      r.ru_nvcsw - base.ru_nvcsw, r.ru_nivcsw - base.ru_nivcsw, r.ru_maxrss,
      idle);
}
