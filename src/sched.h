#ifndef SCHED_H
#define SCHED_H

#include <time.h>

/*
 * The queue of jobs that wait for a free worker slot, and the rule that
 * decides which one goes next.
 *
 * The scheduler only keeps what the policy needs: the id, the priority and
 * the time the job was submitted. Everything else about a job (command,
 * state, output) lives in the job table (jobs.c). The queue has its own
 * mutex, so callers never lock anything themselves.
 */

enum sched_policy {
    POLICY_FIFO,           /* the oldest job first */
    POLICY_PRIORITY_AGING  /* the highest priority first; waiting raises it */
};

/* Priority goes from 0 (normal, the client's default) to 9 (most urgent). */
#define SCHED_MAX_PRIORITY 9

/* A waiting job gains one priority point every SCHED_AGING_SECONDS.
 * So a priority-0 job waits at most 9 * 5 = 45 s before it is level with
 * a fresh priority-9 job and wins on age. Nothing starves. */
#define SCHED_AGING_SECONDS 5

/* Why a job was picked: printed by the server, used as the trace in the report. */
struct sched_pick {
    int id;        /* 7 for T2-7 */
    int priority;  /* the priority the client asked for */
    int waited;    /* seconds in the queue */
    int score;     /* priority + aging bonus, the number that won */
};

void sched_init(enum sched_policy policy);
const char *sched_policy_name(void);

/* Put a job at the end of the queue. submitted = time(NULL) at submit, or
 * the original submit time when a job is queued again after a restart.
 * Returns 0, or -1 if the queue is full. */
int sched_add(int id, int priority, time_t submitted);

/* Take the next job out of the queue. Returns 1 and fills *pick,
 * or 0 if nothing is waiting. */
int sched_next(struct sched_pick *pick);

/* Take a queued job out (cancel). Returns 1 if it was there, 0 if not. */
int sched_remove(int id);

int sched_size(void);

#endif
