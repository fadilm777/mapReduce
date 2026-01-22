#ifndef JOBS_H
#define JOBS_H

// function pointer type
typedef void (*thread_func_t)(void *arg);

typedef struct ThreadPool_job_t {
  thread_func_t func;            // function pointer
  void *arg;                     // arguments for that function
  long size;                     // size of the job
  struct ThreadPool_job_t *next; // pointer to the next job in the queue
                                 // add other members if needed
} ThreadPool_job_t;

typedef struct {
  long size;              // no. jobs in the queue
  ThreadPool_job_t *head; // pointer to the first (shortest) job
                          // add other members if needed
} ThreadPool_job_queue_t;

/**
 * Initialize a job queue to an empty state
 * Parameters:
 *     queue - Pointer to the job queue to initialize
 * Return:
 *     void
 */
void init_queue(ThreadPool_job_queue_t *queue);

/**
 * Insert a job into the queue in ascending order by size (priority queue)
 * Jobs with smaller sizes are placed earlier in the queue for higher priority.
 * Parameters:
 *     queue - Pointer to the job queue
 *     func - Pointer to the function you wish the job to call
 *     size  - Size/priority of the job
 *     arg   - Argument to pass to the job function
 * Return:
 *     void
 */
void push_job(ThreadPool_job_queue_t *queue, thread_func_t func, long size,
              void *arg);

/**
 * Clean up and free all jobs in the queue
 * Parameters:
 *     queue - Pointer to the job queue to clean
 * Return:
 *     void
 */
void clean_queue(ThreadPool_job_queue_t *queue);

/**
 * Remove and return a copy of the job at the head of the queue
 * Parameters:
 *     queue - Pointer to the job queue
 * Return:
 *     ThreadPool_job_t - A copy of the dequeued job (by value)
 */
ThreadPool_job_t dequeue(ThreadPool_job_queue_t *queue);

#endif
