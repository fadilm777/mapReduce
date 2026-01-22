#include "threadpool.h"
#include "jobs/jobs.h"
#include <pthread.h>
#include <stdbool.h>
#include <stdlib.h>

/**
 * Create a thread pool with the specified number of worker threads
 * Initializes all synchronization primitives and starts worker threads.
 * Parameters:
 *     num - Number of worker threads to create
 * Return:
 *     ThreadPool_t* - Pointer to the newly created thread pool
 */
ThreadPool_t *ThreadPool_create(unsigned int num) {
  ThreadPool_t *tp = malloc(sizeof(ThreadPool_t));
  tp->threads = malloc(num * sizeof(pthread_t));

  init_queue(&(tp->jobs));
  tp->thread_num = num;
  tp->waiting = 0;
  tp->shutdown = false;

  // Initialize synchronization primitives
  pthread_mutex_init(&(tp->lock), NULL);
  pthread_cond_init(&(tp->notEmpty), NULL); // Signals when jobs are available
  pthread_cond_init(&(tp->isEmpty), NULL);  // Signals when queue becomes empty
  pthread_cond_init(&(tp->idle), NULL); // Signals when a thread becomes idle

  // Create and start worker threads
  for (unsigned int i = 0; i < num; i++) {
    pthread_create(&tp->threads[i], NULL, Thread_run, tp);
  }

  return tp;
}

/**
 * Destroy the thread pool and clean up all resources
 * Signals all threads to shut down, waits for them to finish, and frees memory.
 * Parameters:
 *     tp - Pointer to the thread pool to destroy
 * Return:
 *     void
 */
void ThreadPool_destroy(ThreadPool_t *tp) {
  if (tp != NULL) {
    // Signal shutdown to all worker threads
    pthread_mutex_lock(&(tp->lock));
    tp->shutdown = true;
    pthread_cond_broadcast(&(tp->notEmpty)); // Wake up all waiting threads
    pthread_mutex_unlock(&(tp->lock));

    // Wait for all threads to finish
    for (int i = 0; i < tp->thread_num; i++) {
      pthread_join(tp->threads[i], NULL);
    }

    // Clean up resources
    clean_queue(&(tp->jobs));
    free(tp->threads);
    pthread_mutex_destroy(&(tp->lock));
    pthread_cond_destroy(&(tp->notEmpty));
    pthread_cond_destroy(&(tp->isEmpty));
    pthread_cond_destroy(&(tp->idle));
    free(tp);
  }
}

/**
 * Add a job to the thread pool's work queue
 * The job will be executed by an available worker thread.
 * Parameters:
 *     tp   - Pointer to the thread pool
 *     func - Pointer to the function you wish the job to call
 *     size - Size/priority of the job (affects queue ordering)
 *     arg  - Argument to pass to the job function
 * Return:
 *     bool - true if job was added successfully, false otherwise
 */
bool ThreadPool_add_job(ThreadPool_t *tp, thread_func_t func, long size,
                        void *arg) {
  if (tp != NULL) {
    pthread_mutex_lock(&(tp->lock));

    // Add job to the priority queue
    push_job(&(tp->jobs), func, size, arg);

    // Signal a waiting thread that work is available
    pthread_cond_signal(&(tp->notEmpty));

    pthread_mutex_unlock(&(tp->lock));
    return true;
  }

  return false;
}

/**
 * Get a job from the job queue of the ThreadPool object
 * Parameters:
 *     tp - Pointer to the ThreadPool object
 * Return:
 *     ThreadPool_job_t - Next job to run
 */
ThreadPool_job_t ThreadPool_get_job(ThreadPool_t *tp) {
  ThreadPool_job_t job = dequeue(&(tp->jobs));

  // If queue is now empty, signal waiting threads
  if (tp->jobs.size == 0) {
    pthread_cond_signal(&(tp->isEmpty));
  }
  return job;
}

/**
 * Worker thread function that continuously processes jobs from the queue
 * Each worker thread runs this function, waiting for jobs and executing them.
 * Parameters:
 *     arg - Pointer to the ThreadPool_t structure (cast from void*)
 * Return:
 *     void* - Always returns NULL
 */
void *Thread_run(void *arg) {
  ThreadPool_t *tp = (ThreadPool_t *)arg;

  while (1) {
    pthread_mutex_lock(&(tp->lock));

    // Wait for work or shutdown signal
    while (tp->jobs.size == 0 && !tp->shutdown) {
      (tp->waiting)++;
      pthread_cond_signal(&(tp->idle)); // Signal that this thread is idle
      pthread_cond_wait(&(tp->notEmpty), &(tp->lock)); // Wait for work
      (tp->waiting)--;
    }

    // Check if shutdown was signaled
    if (tp->shutdown) {
      pthread_mutex_unlock(&(tp->lock));
      break;
    }

    // Get and execute a job
    ThreadPool_job_t job = ThreadPool_get_job(tp);
    pthread_mutex_unlock(&(tp->lock));

    job.func(job.arg); // Execute the job
  }

  return NULL;
}

/**
 * Wait for all jobs in the queue to complete and all threads to become idle
 * Blocks until the job queue is empty and all worker threads are waiting.
 * Parameters:
 *     tp - Pointer to the thread pool
 * Return:
 *     void
 */
void ThreadPool_check(ThreadPool_t *tp) {
  pthread_mutex_lock(&(tp->lock));

  // Wait until the job queue is empt
  while (tp->jobs.size != 0) {
    pthread_cond_wait(&(tp->isEmpty), &(tp->lock));
  }

  // Wait until all threads are idle
  while (tp->waiting < tp->thread_num) {
    pthread_cond_wait(&(tp->idle), &(tp->lock));
  }

  pthread_mutex_unlock(&(tp->lock));
  return;
}
