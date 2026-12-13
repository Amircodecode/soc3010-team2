#ifndef JOBS_H
#define JOBS_H

#include <stdbool.h>
#include <stddef.h>
#include <time.h>

#define JOB_COMMAND_CAPACITY 4096
#define JOB_OUTPUT_PATH_CAPACITY 64

enum job_state {
    JOB_QUEUED,
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED_TIMEOUT,
    JOB_KILLED_SIGNAL,
    JOB_CANCELLED
};

struct job {
    int number;
    char command[JOB_COMMAND_CAPACITY];
    int timeout;
    int priority;
    enum job_state state;
    int exit_code;
    int signal_number;
    int worker_id;
    time_t submitted_at;
    char output_path[JOB_OUTPUT_PATH_CAPACITY];
};

int job_new(const char *command, int timeout, int priority);
bool job_find(int number, struct job *out);

bool job_change(int number, enum job_state expected_state,
                enum job_state new_state, int result, int worker_id);

bool job_status_line(int number, char *buffer, size_t capacity);
/* Call before starting the threads. The caller owns the descriptor. */
void jobs_attach_journal(int fd);
/* Restore an empty table before starting the server threads. */
bool jobs_restore(const char *path);
bool job_save_output(int number, const void *data, size_t size);
enum job_fetch_result {
    JOB_FETCH_OK,
    JOB_FETCH_UNKNOWN,
    JOB_FETCH_NOT_FINISHED,
    JOB_FETCH_IO_ERROR
};

/* On success, the caller reads and closes *fd. */
enum job_fetch_result job_open_output(int number, int *fd);
enum job_cancel_result {
    JOB_CANCEL_OK,
    JOB_CANCEL_NEEDS_WORKER,
    JOB_CANCEL_ALREADY_FINISHED,
    JOB_CANCEL_UNKNOWN,
    JOB_CANCEL_IO_ERROR
};

/* For JOB_CANCEL_NEEDS_WORKER, returns the assigned worker through worker_id. */
enum job_cancel_result job_request_cancel(int number, int *worker_id);
bool job_finish_from_worker(int number, int worker_id, enum job_state state,
                            int result, const void *data, size_t size);
/* Returns queued job numbers in submission order. Caller frees *numbers. */

bool jobs_list_queued(int **numbers, size_t *count);
/* Returns the number of jobs successfully requeued, oldest first.
 * Sets *numbers to NULL if none were requeued. Caller frees *numbers.
 */
size_t jobs_worker_gone(int worker_id, int **numbers);
#endif
