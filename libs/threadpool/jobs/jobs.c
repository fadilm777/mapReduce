#include "jobs.h"
#include <stdlib.h>

/**
 * Initialize a job queue to an empty state
 * Parameters:
 *     queue - Pointer to the job queue to initialize
 * Return:
 *     void
 */
void init_queue(ThreadPool_job_queue_t *queue) {
  if (!queue)
    return;
  queue->size = 0;
  queue->head = NULL;
}

/**
 * Create a new job with the specified function, size, and arguments to the
 * function.
 * Parameters:
 *     func - Pointer to the function you wish the job to call
 *     size - Size/priority of the job (smaller = higher priority)
 *     arg  - Argument to pass to the job function
 * Return:
 *     ThreadPool_job_t* - Pointer to the newly created job
 */
ThreadPool_job_t *create_job(thread_func_t func, long size, void *arg) {
  ThreadPool_job_t *new_job = malloc(sizeof(ThreadPool_job_t));
  new_job->func = func;
  new_job->size = size;
  new_job->arg = arg;
  new_job->next = NULL;

  return new_job;
}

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
              void *arg) {
  ThreadPool_job_t *job = create_job(func, size, arg);
  // Special case: insert at head if queue is empty or new job has highest
  // priority
  if (queue->head == NULL || (queue->head)->size >= job->size) {
    job->next = queue->head;
    queue->head = job;
    (queue->size)++;
    return;
  }

  // Traverse the queue till insertion point is found
  ThreadPool_job_t *current = queue->head;
  while (current->next != NULL && current->next->size < job->size) {
    current = current->next;
  }

  // Insert after insertion point
  job->next = current->next;
  current->next = job;
  (queue->size)++;
}

/**
 * Clean up and free all jobs in the queue
 * Parameters:
 *     queue - Pointer to the job queue to clean
 * Return:
 *     void
 */
void clean_queue(ThreadPool_job_queue_t *queue) {
  if (!queue)
    return;

  ThreadPool_job_t *current = queue->head;
  ThreadPool_job_t *next;

  // Free each job node in the queue
  while (current != NULL) {
    next = current->next;
    free(current);
    current = next;
  }

  queue->head = NULL;
  queue->size = 0;
}

/**
 * Remove and return a copy of the job at the head of the queue
 * Parameters:
 *     queue - Pointer to the job queue
 * Return:
 *     ThreadPool_job_t - A copy of the dequeued job (by value)
 */
ThreadPool_job_t dequeue(ThreadPool_job_queue_t *queue) {
  ThreadPool_job_t job = *(queue->head); // Copy the job struct
  ThreadPool_job_t *temp = queue->head;

  // Update queue head and free the node
  queue->head = queue->head->next;
  free(temp);
  (queue->size)--;

  job.next = NULL;
  return job;
}
