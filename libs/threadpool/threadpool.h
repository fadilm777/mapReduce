#ifndef THREADPOOL_H
#define THREADPOOL_H
#include "jobs/jobs.h"
#include <pthread.h>
#include <stdbool.h>

typedef struct {
  pthread_t *threads;          // pointer to the array of thread handles
  ThreadPool_job_queue_t jobs; // queue of jobs waiting for a thread to run
  int thread_num;              // number of threads in the pool
  int waiting;                 // count the number of threads waiting
  pthread_mutex_t lock;        // mutex lock
  pthread_cond_t notEmpty; // condition variable to check if queue is not empty
  pthread_cond_t isEmpty;  // condition variable to check if queue is empty
  pthread_cond_t idle;     // condition variable to check if a thread is idle
  bool shutdown;
} ThreadPool_t;

/**
 * C style constructor for creating a new ThreadPool object
 * Parameters:
 *     num - Number of threads to create
 * Return:
 *     ThreadPool_t* - Pointer to the newly created ThreadPool object
 */
ThreadPool_t *ThreadPool_create(unsigned int num);

/**
 * C style destructor to destroy a ThreadPool object
 * Parameters:
 *     tp - Pointer to the ThreadPool object to be destroyed
 */
void ThreadPool_destroy(ThreadPool_t *tp);

/**
 * Add a job to the ThreadPool's job queue
 * Parameters:
 *     tp   - Pointer to the ThreadPool object
 *     func - Pointer to the function that will be called by the serving thread
 *     arg  - Arguments for that function
 * Return:
 *     true  - On success
 *     false - Otherwise
 */
bool ThreadPool_add_job(ThreadPool_t *tp, thread_func_t func, long size,
                        void *arg);

/**
 * Start routine of each thread in the ThreadPool Object
 * In a loop, check the job queue, get a job (if any) and run it
 * Parameters:
 *     tp - Pointer to the ThreadPool object containing this thread
 */
void *Thread_run(void *arg);

/**
 * Ensure that all threads are idle and the job queue is empty before returning
 * Parameters:
 *     tp - Pointer to the ThreadPool object
 */
void ThreadPool_check(ThreadPool_t *tp);

#endif
