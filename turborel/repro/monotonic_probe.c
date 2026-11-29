/*
 * How CLOCK_MONOTONIC looks to a process under libfaketime: threads read it
 * through libc's clock_gettime, as Rust's std::time::Instant does, and
 * through the system call, which libfaketime does not see. Each read is
 * taken under one lock and compared with the last read of any thread, so a
 * clock that goes backwards, within a thread or between threads, is counted.
 *
 *   cc -O2 -pthread -o monotonic_probe monotonic_probe.c
 *   faketime -m -f "+0s x1.0" ./monotonic_probe 4 200000
 */
#define _GNU_SOURCE
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static int64_t last = 0;
static long backwards = 0;
static int64_t worst_back = 0;
static int64_t max_skew = 0;
static int64_t min_skew = INT64_MAX;
static long reads = 0;

static int64_t ns(struct timespec t) { return (int64_t)t.tv_sec * 1000000000 + t.tv_nsec; }

static void *run(void *arg) {
    long n = *(long *)arg;
    for (long i = 0; i < n; i++) {
        struct timespec a, k;
        pthread_mutex_lock(&lock);
        clock_gettime(CLOCK_MONOTONIC, &a);
        syscall(SYS_clock_gettime, CLOCK_MONOTONIC, &k);
        int64_t v = ns(a), skew = ns(a) - ns(k);
        if (v < last) {
            backwards++;
            if (last - v > worst_back) worst_back = last - v;
        }
        if (v > last) last = v;
        if (skew > max_skew) max_skew = skew;
        if (skew < min_skew) min_skew = skew;
        reads++;
        pthread_mutex_unlock(&lock);
        if (i % 1000 == 0) usleep(100);
    }
    return NULL;
}

int main(int argc, char **argv) {
    int threads = argc > 1 ? atoi(argv[1]) : 4;
    long n = argc > 2 ? atol(argv[2]) : 100000;
    pthread_t t[64];
    if (threads > 64) threads = 64;
    for (int i = 0; i < threads; i++) pthread_create(&t[i], NULL, run, &n);
    for (int i = 0; i < threads; i++) pthread_join(t[i], NULL);
    printf("{:threads %d, :reads %ld, :backwards %ld, :worst-backwards-ns %lld, "
           ":libc-minus-syscall-ns [%lld %lld]}\n",
           threads, reads, backwards, (long long)worst_back,
           (long long)min_skew, (long long)max_skew);
    return 0;
}
