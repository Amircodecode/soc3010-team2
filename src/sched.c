#include "sched.h"

#include <pthread.h>
#include <string.h>

#define SCHED_CAPACITY 1024

struct entry {
    int id;
    int priority;
    time_t submitted;
};

/* The queue is kept in arrival order: queue[0] is the oldest job.
 * FIFO simply takes queue[0]; priority scans the whole array. */
static struct entry queue[SCHED_CAPACITY];
static int count;
static enum sched_policy policy = POLICY_FIFO;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

void sched_init(enum sched_policy chosen)
{
    pthread_mutex_lock(&lock);
    policy = chosen;
    count = 0;
    pthread_mutex_unlock(&lock);
}

const char *sched_policy_name(void)
{
    return policy == POLICY_FIFO ? "FIFO" : "priority with aging";
}

static int seconds_waited(const struct entry *e, time_t now)
{
    return now > e->submitted ? (int)(now - e->submitted) : 0;
}

static int score(const struct entry *e, time_t now)
{
    return e->priority + seconds_waited(e, now) / SCHED_AGING_SECONDS;
}

/* Index of the job that should run next. The comparison is strict (>),
 * so on equal scores the older job wins: within one score it is FIFO. */
static int best_index(time_t now)
{
    int best = 0;

    if (policy == POLICY_FIFO)
        return 0;

    for (int i = 1; i < count; i++) {
        if (score(&queue[i], now) > score(&queue[best], now))
            best = i;
    }
    return best;
}

/* Remove queue[i] and close the gap, keeping arrival order. */
static void take_out(int i)
{
    memmove(&queue[i], &queue[i + 1], (size_t)(count - i - 1) * sizeof queue[0]);
    count--;
}

int sched_add(int id, int priority, time_t submitted)
{
    int result = -1;

    if (priority < 0)
        priority = 0;
    if (priority > SCHED_MAX_PRIORITY)
        priority = SCHED_MAX_PRIORITY;

    pthread_mutex_lock(&lock);
    if (count < SCHED_CAPACITY) {
        queue[count].id = id;
        queue[count].priority = priority;
        queue[count].submitted = submitted;
        count++;
        result = 0;
    }
    pthread_mutex_unlock(&lock);
    return result;
}

int sched_next(struct sched_pick *pick)
{
    time_t now = time(NULL);
    int i;

    pthread_mutex_lock(&lock);
    if (count == 0) {
        pthread_mutex_unlock(&lock);
        return 0;
    }

    i = best_index(now);
    pick->id = queue[i].id;
    pick->priority = queue[i].priority;
    pick->waited = seconds_waited(&queue[i], now);
    pick->score = score(&queue[i], now);
    take_out(i);

    pthread_mutex_unlock(&lock);
    return 1;
}

int sched_remove(int id)
{
    int found = 0;

    pthread_mutex_lock(&lock);
    for (int i = 0; i < count; i++) {
        if (queue[i].id == id) {
            take_out(i);
            found = 1;
            break;
        }
    }
    pthread_mutex_unlock(&lock);
    return found;
}

int sched_size(void)
{
    int n;

    pthread_mutex_lock(&lock);
    n = count;
    pthread_mutex_unlock(&lock);
    return n;
}
