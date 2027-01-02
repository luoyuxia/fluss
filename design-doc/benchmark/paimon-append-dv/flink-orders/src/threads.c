// SPDX-License-Identifier: Apache-2.0
// Sample only the benchmark child process passed in by profile.sh (macOS).
#include <libproc.h>
#include <mach/mach_time.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <sys/time.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc != 2) {
        return 1;
    }
    int pid = atoi(argv[1]);
    uint64_t ids[4096];
    struct proc_threadinfo t;
    struct rusage_info_v2 stats;
    struct timeval tv;
    mach_timebase_info_data_t scale;
    mach_timebase_info(&scale);
    double factor = (double)scale.numer / scale.denom;
    printf("ms\tid\tuser_ns\tkernel_ns\tname\n");
    while (!proc_pid_rusage(pid, RUSAGE_INFO_V2, (rusage_info_t *)&stats)) {
        gettimeofday(&tv, NULL);
        long long now = tv.tv_sec * 1000LL + tv.tv_usec / 1000;
        printf("%lld\t0\t%.0f\t%.0f\tProcess\n", now, stats.ri_user_time * factor, stats.ri_system_time * factor);
        int n = proc_pidinfo(pid, PROC_PIDLISTTHREADS, 0, ids, sizeof(ids));
        for (int i = 0; i < n / (int)sizeof(uint64_t); i++) {
            if (proc_pidinfo(pid, PROC_PIDTHREADINFO, ids[i], &t, sizeof(t)) == sizeof(t)) {
                printf("%lld\t%llu\t%llu\t%llu\t%s\n", now, ids[i],
                       t.pth_user_time, t.pth_system_time, t.pth_name);
            }
        }
        fflush(stdout);
        usleep(50000);
    }
    return 0;
}
