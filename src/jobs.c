#include "jobs.h"

#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TEAM_NUMBER 2

struct job_entry {
    struct job job;
    struct job_entry *next;
};

static struct job_entry *jobs;
static int last_job_number;
static pthread_mutex_t jobs_mutex = PTHREAD_MUTEX_INITIALIZER;

int job_new(const char *command, int timeout, int priority)
{
    if (command == NULL || command[0] == '\0' ||
        timeout < 1 || priority < 0 || priority > 9) {
        return -1;
    }

    size_t command_length = strlen(command);
    if (command_length >= JOB_COMMAND_CAPACITY) {
        return -1;
    }

    struct job_entry *entry = calloc(1, sizeof *entry);
    if (entry == NULL) {
        return -1;
    }

    memcpy(entry->job.command, command, command_length + 1);
    entry->job.timeout = timeout;
    entry->job.priority = priority;
    entry->job.state = JOB_QUEUED;
    entry->job.worker_id = -1;
    entry->job.submitted_at = time(NULL);

    pthread_mutex_lock(&jobs_mutex);

    if (last_job_number == INT_MAX) {
        pthread_mutex_unlock(&jobs_mutex);
        free(entry);
        return -1;
    }

    int number = ++last_job_number;
    entry->job.number = number;
    snprintf(entry->job.output_path, sizeof entry->job.output_path,
             "out/T%d-%d", TEAM_NUMBER, number);

    entry->next = jobs;
    jobs = entry;

    pthread_mutex_unlock(&jobs_mutex);
    return number;
}

bool job_find(int number, struct job *out)
{
    if (out == NULL) {
        return false;
    }

    pthread_mutex_lock(&jobs_mutex);

    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        if (entry->job.number == number) {
            *out = entry->job;
            pthread_mutex_unlock(&jobs_mutex);
            return true;
        }
    }

    pthread_mutex_unlock(&jobs_mutex);
    return false;
}
bool job_change(int number, enum job_state expected_state,
                enum job_state new_state, int result, int worker_id)
{
    bool can_start = expected_state == JOB_QUEUED &&
                     new_state == JOB_RUNNING && worker_id >= 0;
    bool can_cancel_queued = expected_state == JOB_QUEUED &&
                             new_state == JOB_CANCELLED;
    bool can_finish = expected_state == JOB_RUNNING &&
                      (new_state == JOB_DONE ||
                       new_state == JOB_KILLED_TIMEOUT ||
                       new_state == JOB_KILLED_SIGNAL ||
                       new_state == JOB_CANCELLED);

    if (!can_start && !can_cancel_queued && !can_finish) {
        return false;
    }

    pthread_mutex_lock(&jobs_mutex);

    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        struct job *job = &entry->job;
        if (job->number != number) {
            continue;
        }

        if (job->state != expected_state) {
            pthread_mutex_unlock(&jobs_mutex);
            return false;
        }

        job->state = new_state;
        job->exit_code = new_state == JOB_DONE ? result : 0;
        job->signal_number = new_state == JOB_KILLED_SIGNAL ? result : 0;
        job->worker_id = new_state == JOB_RUNNING ? worker_id : -1;

        pthread_mutex_unlock(&jobs_mutex);
        return true;
    }

    pthread_mutex_unlock(&jobs_mutex);
    return false;
}

bool job_status_line(int number, char *buffer, size_t capacity)
{
    if (buffer == NULL || capacity == 0) {
        return false;
    }

    struct job job;
    const char *status = "UNKNOWN";
    int detail = 0;
    bool has_detail = false;

    if (job_find(number, &job)) {
        switch (job.state) {
        case JOB_QUEUED:
            status = "QUEUED";
            break;
        case JOB_RUNNING:
            status = "RUNNING";
            break;
        case JOB_DONE:
            status = "DONE";
            detail = job.exit_code;
            has_detail = true;
            break;
        case JOB_KILLED_TIMEOUT:
            status = "KILLED TIMEOUT";
            break;
        case JOB_KILLED_SIGNAL:
            status = "KILLED SIGNAL";
            detail = job.signal_number;
            has_detail = true;
            break;
        case JOB_CANCELLED:
            status = "CANCELLED";
            break;
        }
    }

    int length;
    if (has_detail) {
        length = snprintf(buffer, capacity, "T%d-%d %s %d",
                          TEAM_NUMBER, number, status, detail);
    } else {
        length = snprintf(buffer, capacity, "T%d-%d %s",
                          TEAM_NUMBER, number, status);
    }

    return length >= 0 && (size_t)length < capacity;
}
