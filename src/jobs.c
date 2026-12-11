#include "jobs.h"
#include "journal.h"
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#define TEAM_NUMBER 2

struct job_entry {
    struct job job;
    struct job_entry *next;
};

static struct job_entry *jobs;
static int last_job_number;
static pthread_mutex_t jobs_mutex = PTHREAD_MUTEX_INITIALIZER;
static int journal_fd = -1;
static bool journal_failed;

static bool format_status(int number, const struct job *job,
                          char *buffer, size_t capacity);

void jobs_attach_journal(int fd)
{
    journal_fd = fd;
}

static bool append_event_locked(const char *line)
{
    if (journal_failed) {
        return false;
    }

    if (journal_fd >= 0 && journal_append(journal_fd, line) == -1) {
        journal_failed = true;
        return false;
    }

    return true;
}

static void insert_job(struct job_entry *entry, int number)
{
    entry->job.number = number;
    snprintf(entry->job.output_path, sizeof entry->job.output_path,
             "out/T%d-%d", TEAM_NUMBER, number);

    entry->next = jobs;
    jobs = entry;
    last_job_number = number;
}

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

    int number = last_job_number + 1;
char line[JOURNAL_LINE];

int length = snprintf(line, sizeof line, "SUBMIT T%d-%d %d %d %s",
                      TEAM_NUMBER, number, timeout, priority, command);

if (length < 0 || (size_t)length >= sizeof line ||
    strchr(command, '\n') != NULL || !append_event_locked(line)) {
    pthread_mutex_unlock(&jobs_mutex);
    free(entry);
    return -1;
}

    insert_job(entry, number);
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
static bool record_state_locked(struct job *job, enum job_state new_state,
                                int result, int worker_id)
{
    struct job updated = *job;
    updated.state = new_state;
    updated.exit_code = new_state == JOB_DONE ? result : 0;
    updated.signal_number = new_state == JOB_KILLED_SIGNAL ? result : 0;
    updated.worker_id = new_state == JOB_RUNNING ? worker_id : -1;

    char line[JOURNAL_LINE] = "STATE ";
    const size_t prefix_length = sizeof "STATE " - 1;

    if (!format_status(job->number, &updated, line + prefix_length,
                       sizeof line - prefix_length) ||
        !append_event_locked(line)) {
        return false;
    }

    *job = updated;
    return true;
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

                bool changed = record_state_locked(job, new_state, result, worker_id);
        pthread_mutex_unlock(&jobs_mutex);
        return changed;
    }

    pthread_mutex_unlock(&jobs_mutex);
    return false;
}

static bool format_status(int number, const struct job *job,
                          char *buffer, size_t capacity)
{
    if (buffer == NULL || capacity == 0) {
        return false;
    }


    const char *status = "UNKNOWN";
    int detail = 0;
    bool has_detail = false;

    if (job!=NULL) {
        switch (job->state) {
        case JOB_QUEUED:
            status = "QUEUED";
            break;
        case JOB_RUNNING:
            status = "RUNNING";
            break;
        case JOB_DONE:
            status = "DONE";
            detail = job->exit_code;
            has_detail = true;
            break;
        case JOB_KILLED_TIMEOUT:
            status = "KILLED TIMEOUT";
            break;
        case JOB_KILLED_SIGNAL:
            status = "KILLED SIGNAL";
            detail = job->signal_number;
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
bool job_status_line(int number, char *buffer, size_t capacity)
{
    struct job job;
    const struct job *found = job_find(number, &job) ? &job : NULL;

    return format_status(number, found, buffer, capacity);
}



static bool parse_number(const char **cursor, int minimum, int maximum,
                         char delimiter, int *result)
{
    const char *start = *cursor;
    if (*start < '0' || *start > '9') {
        return false;
    }

    char *end;
    errno = 0;
    long value = strtol(start, &end, 10);
    if (errno == ERANGE || value < minimum || value > maximum ||
        *end != delimiter) {
        return false;
    }

    *result = (int)value;
    *cursor = delimiter == '\0' ? end : end + 1;
    return true;
}

static bool restore_submit(int number, const char *fields)
{
    int timeout;
    int priority;

    if (number <= last_job_number ||
        !parse_number(&fields, 1, INT_MAX, ' ', &timeout) ||
        !parse_number(&fields, 0, 9, ' ', &priority) ||
        *fields == '\0' || strlen(fields) >= JOB_COMMAND_CAPACITY) {
        return true;
    }

    struct job_entry *entry = calloc(1, sizeof *entry);
    if (entry == NULL) {
        return false;
    }

    strcpy(entry->job.command, fields);
    entry->job.timeout = timeout;
    entry->job.priority = priority;
    entry->job.state = JOB_QUEUED;
    entry->job.worker_id = -1;
    entry->job.submitted_at = time(NULL);

    insert_job(entry, number);
    return true;
}

static void restore_state(int number, const char *fields)
{
    enum job_state state;
    int result = 0;

    if (strcmp(fields, "QUEUED") == 0) {
        state = JOB_QUEUED;
    } else if (strcmp(fields, "RUNNING") == 0) {
        state = JOB_RUNNING;
    } else if (strcmp(fields, "CANCELLED") == 0) {
        state = JOB_CANCELLED;
    } else if (strcmp(fields, "KILLED TIMEOUT") == 0) {
        state = JOB_KILLED_TIMEOUT;
    } else if (strncmp(fields, "DONE ", 5) == 0) {
        fields += 5;
        if (!parse_number(&fields, 0, 255, '\0', &result)) {
            return;
        }
        state = JOB_DONE;
    } else if (strncmp(fields, "KILLED SIGNAL ", 14) == 0) {
        fields += 14;
        if (!parse_number(&fields, 1, INT_MAX, '\0', &result)) {
            return;
        }
        state = JOB_KILLED_SIGNAL;
    } else {
        return;
    }

    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        struct job *job = &entry->job;
        if (job->number == number) {
            job->state = state;
            job->exit_code = state == JOB_DONE ? result : 0;
            job->signal_number = state == JOB_KILLED_SIGNAL ? result : 0;
            return;
        }
    }
}

static bool apply_replay_line(const char *line)
{
    bool is_submit = strncmp(line, "SUBMIT ", 7) == 0;
    if (!is_submit && strncmp(line, "STATE ", 6) != 0) {
        return true;
    }

    const char *fields = line + (is_submit ? 7 : 6);
    if (*fields != 'T') {
        return true;
    }
    fields++;

    int team;
    int number;
    if (!parse_number(&fields, TEAM_NUMBER, TEAM_NUMBER, '-', &team) ||
        !parse_number(&fields, 1, INT_MAX, ' ', &number)) {
        return true;
    }

    if (is_submit) {
        return restore_submit(number, fields);
    }

    restore_state(number, fields);
    return true;
}

bool jobs_restore(const char *path)
{
    if (jobs != NULL || journal_fd >= 0) {
        return false;
    }

    int reader = journal_read_open(path);
    if (reader < 0) {
        return errno == ENOENT;
    }

    char line[JOURNAL_LINE];
    while (journal_next(reader, line, sizeof line) == 1) {
        if (!apply_replay_line(line)) {
            journal_read_close(reader);
            return false;
        }
    }
    journal_read_close(reader);

    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        if (entry->job.state == JOB_RUNNING) {
            entry->job.state = JOB_QUEUED;
        }
    }

    return true;
}

static bool save_output(const char *output_path, const void *data, size_t size)
{
    if (data == NULL && size != 0) {
        return false;
    }

    if (mkdir("out", 0755) == -1 && errno != EEXIST) {
        return false;
    }

    char temporary_path[JOB_OUTPUT_PATH_CAPACITY + sizeof ".tmp.XXXXXX"];
    snprintf(temporary_path, sizeof temporary_path, "%s.tmp.XXXXXX",
             output_path);

    int fd = mkstemp(temporary_path);
    if (fd == -1) {
        return false;
    }

    FILE *output = fdopen(fd, "wb");
    if (output == NULL) {
        close(fd);
        unlink(temporary_path);
        return false;
    }

    bool saved = (size == 0 || fwrite(data, 1, size, output) == size) &&
                 fflush(output) == 0 &&
                 fsync(fd) == 0;

    if (fclose(output) == EOF) {
        saved = false;
    }

    if (!saved || rename(temporary_path, output_path) == -1) {
        unlink(temporary_path);
        return false;
    }

    return true;
}
bool job_save_output(int number, const void *data, size_t size)
{
    struct job job;
    return job_find(number, &job) && save_output(job.output_path, data, size);
}
enum job_fetch_result job_open_output(int number, int *fd)
{
    if (fd == NULL) {
        return JOB_FETCH_IO_ERROR;
    }
    *fd = -1;

    struct job job;
    if (!job_find(number, &job)) {
        return JOB_FETCH_UNKNOWN;
    }

    if (job.state == JOB_QUEUED || job.state == JOB_RUNNING) {
        return JOB_FETCH_NOT_FINISHED;
    }

    *fd = open(job.output_path, O_RDONLY | O_CLOEXEC);
    return *fd >= 0 ? JOB_FETCH_OK : JOB_FETCH_IO_ERROR;
}
enum job_cancel_result job_request_cancel(int number, int *worker_id)
{
    if (worker_id == NULL) {
        return JOB_CANCEL_IO_ERROR;
    }
    *worker_id = -1;

    pthread_mutex_lock(&jobs_mutex);

    enum job_cancel_result result = JOB_CANCEL_UNKNOWN;

    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        struct job *job = &entry->job;
        if (job->number != number) {
            continue;
        }

        if (job->state == JOB_QUEUED) {
            if (save_output(job->output_path, NULL, 0) &&
                record_state_locked(job, JOB_CANCELLED, 0, -1)) {
                result = JOB_CANCEL_OK;
            } else {
                result = JOB_CANCEL_IO_ERROR;
            }
        } else if (job->state == JOB_RUNNING) {
            *worker_id = job->worker_id;
            result = JOB_CANCEL_NEEDS_WORKER;
        } else {
            result = JOB_CANCEL_ALREADY_FINISHED;
        }

        break;
    }

    pthread_mutex_unlock(&jobs_mutex);
    return result;
}

bool job_finish_from_worker(int number, int worker_id, enum job_state state,
                            int result, const void *data, size_t size)
{
    switch (state) {
    case JOB_DONE:
        if (result < 0 || result > 255) {
            return false;
        }
        break;
    case JOB_KILLED_SIGNAL:
        if (result <= 0) {
            return false;
        }
        break;
    case JOB_KILLED_TIMEOUT:
    case JOB_CANCELLED:
        break;
    default:
        return false;
    }

    pthread_mutex_lock(&jobs_mutex);

    bool finished = false;
    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        struct job *job = &entry->job;
        if (job->number != number) {
            continue;
        }

        if (job->state == JOB_RUNNING && job->worker_id == worker_id) {
            finished = save_output(job->output_path, data, size) &&
                       record_state_locked(job, state, result, -1);
        }

        break;
    }

    pthread_mutex_unlock(&jobs_mutex);
    return finished;
}
bool jobs_list_queued(int **numbers, size_t *count)
{
    if (numbers == NULL || count == NULL) {
        return false;
    }

    *numbers = NULL;
    *count = 0;

    pthread_mutex_lock(&jobs_mutex);

    size_t queued_count = 0;
    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        if (entry->job.state == JOB_QUEUED) {
            queued_count++;
        }
    }

    if (queued_count == 0) {
        pthread_mutex_unlock(&jobs_mutex);
        return true;
    }

    int *queued = calloc(queued_count, sizeof *queued);
    if (queued == NULL) {
        pthread_mutex_unlock(&jobs_mutex);
        return false;
    }

    /* The list stores newest jobs first. Fill the array from the end. */
    size_t index = queued_count;
    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        if (entry->job.state == JOB_QUEUED) {
            queued[--index] = entry->job.number;
        }
    }

    pthread_mutex_unlock(&jobs_mutex);

    *numbers = queued;
    *count = queued_count;
    return true;
}
size_t jobs_worker_gone(int worker_id, int **numbers)
{
    if (numbers == NULL) {
        return 0;
    }
    *numbers = NULL;

    if (worker_id < 0) {
        return 0;
    }

    pthread_mutex_lock(&jobs_mutex);

    size_t count = 0;
    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        const struct job *job = &entry->job;
        if (job->state == JOB_RUNNING && job->worker_id == worker_id) {
            count++;
        }
    }

    if (count == 0) {
        pthread_mutex_unlock(&jobs_mutex);
        return 0;
    }

    int *requeued = calloc(count, sizeof *requeued);
    if (requeued == NULL) {
        pthread_mutex_unlock(&jobs_mutex);
        return 0;
    }

    size_t remaining = count;
    for (struct job_entry *entry = jobs; entry != NULL; entry = entry->next) {
        struct job *job = &entry->job;
        if (job->state != JOB_RUNNING || job->worker_id != worker_id) {
            continue;
        }

        if (!record_state_locked(job, JOB_QUEUED, 0, -1)) {
            break;
        }
        requeued[--remaining] = job->number;
    }

    pthread_mutex_unlock(&jobs_mutex);

    size_t requeued_count = count - remaining;
    if (requeued_count == 0) {
        free(requeued);
        return 0;
    }

    if (remaining != 0) {
        memmove(requeued, requeued + remaining,
                requeued_count * sizeof *requeued);
    }

    *numbers = requeued;
    return requeued_count;
}
