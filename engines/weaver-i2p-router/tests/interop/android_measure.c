// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Measure the entire child lifetime, including cold startup and shutdown.
// Sampling /proc on a timer could miss both a short run and a transient peak.
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static long long micros(struct timeval t) {
    return (long long)t.tv_sec * 1000000 + t.tv_usec;
}

static int measure(const char *name, const char *test, int manual) {
    struct timespec start, end;
    struct rusage usage;
    int status;

    printf("begin=%s\n", name);
    if (fflush(stdout) || clock_gettime(CLOCK_MONOTONIC, &start)) {
        return EXIT_FAILURE;
    }
    pid_t pid = fork();
    if (pid < 0) {
        return EXIT_FAILURE;
    }
    if (pid == 0) {
        execl("./profile", "profile", "--exact", test, "--test-threads=1",
              "--nocapture", manual ? "--ignored" : NULL, (char *)NULL);
        _exit(127);
    }
    pid_t finished;
    do {
        finished = wait4(pid, &status, 0, &usage);
    } while (finished < 0 && errno == EINTR);
    if (finished != pid || !WIFEXITED(status) || WEXITSTATUS(status) != 0 ||
        clock_gettime(CLOCK_MONOTONIC, &end) || usage.ru_maxrss <= 0) {
        return EXIT_FAILURE;
    }
    long long rss = usage.ru_maxrss;
#if defined(__linux__)
    rss *= 1024; // Android and Linux report KiB. Darwin reports bytes.
#endif
    long long elapsed = (long long)(end.tv_sec - start.tv_sec) * 1000000000 +
                        end.tv_nsec - start.tv_nsec;
    printf("end=%s max_rss_bytes=%lld user_us=%lld system_us=%lld "
           "elapsed_ns=%lld page_bytes=%ld\n",
           name, rss, micros(usage.ru_utime), micros(usage.ru_stime), elapsed,
           sysconf(_SC_PAGESIZE));
    return EXIT_SUCCESS;
}

int main(void) {
    if (measure("serve", "driver::runtime::tests::revocation_and_clean_stop_cancel_bootstrap_and_fence_address_handles", 0)) {
        return EXIT_FAILURE;
    }
    if (measure("cold", "pressure::cold_start_and_reseed_with_maximum_indices_and_pending_addresses", 0)) {
        return EXIT_FAILURE;
    }
    return measure("pressure", "pressure::sustained_pressure_profile", 1);
}
