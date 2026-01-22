#include "mapreduce.h"
#include "../threadpool/threadpool.h"
#include "partitions/partitions.h"
#include <assert.h>
#include <bits/pthreadtypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/**
 * Structure to hold the set of all partitions
 */
typedef struct Partition_set {
  long size;              // Number of partitions
  Partition **partitions; // Array of partition pointers
} Partition_set;

/**
 * Structure to hold mapper job information
 */
typedef struct Mapper_job {
  Mapper mapper;   // Mapper function pointer
  char *file_name; // Input file name
} Mapper_job;

/**
 * Structure to hold reducer job information
 */
typedef struct Reducer_job {
  Reducer reducer;            // Reducer function pointer
  unsigned int partition_idx; // Index of partition to reduce
} Reducer_job;

// Global partition set accessible by all mapper and reducer functions
Partition_set partition_set;

/**
 * Get the size of a file in bytes
 * Used to determine job priority based on file size.
 * Parameters:
 *     file_name - Name of the file to measure
 * Return:
 *     long - Size of the file in bytes, or 1 if file cannot be opened
 */
long get_job_size(const char *file_name) {
  FILE *fp = fopen(file_name, "rb");

  if (!fp) {
    return 1; // Default size if file can't be opened
  }

  fseek(fp, 0L, SEEK_END); // move to end of file
  long size = ftell(fp);   // get current position = size in bytes
  fclose(fp);
  return size;
}

int filecomp(const void *file1, const void *file2) {
  char *cast_file1 = *(char **)file1;
  char *cast_file2 = *(char **)file2;

  long size1 = get_job_size(cast_file1);
  long size2 = get_job_size(cast_file2);

  if (size1 > size2) {
    return 1;
  } else if (size2 > size1) {
    return -1;
  } else {
    return 0;
  }
}

/**
 * Get the size of a partition (number of key-value pairs)
 * Used to determine reducer job priority.
 * Parameters:
 *     partition_idx - Index of the partition
 * Return:
 *     long - Number of key-value pairs in the partition
 */
long get_reducer_job_size(unsigned int partition_idx) {
  return partition_set.partitions[partition_idx]->size;
}

int partitioncomp(const void *partition1, const void *partition2) {
  Partition *cast_partition1 = *(Partition **)partition1;
  Partition *cast_partition2 = *(Partition **)partition2;

  long size1 = cast_partition1->size;
  long size2 = cast_partition2->size;

  if (size1 > size2) {
    return 1;
  } else if (size2 > size1) {
    return -1;
  } else {
    return 0;
  }
}

/**
 * Wrapper function that executes a mapper job
 * Called by worker threads to run user-defined mapper functions.
 * Parameters:
 *     arg - Pointer to a Mapper_job structure
 * Return:
 *     void
 */
void mapper_wrapper(void *arg) {
  Mapper_job *job = (Mapper_job *)arg;
  job->mapper(job->file_name);

  free(job);
}

/**
 * Run the MapReduce framework
 * Parameters:
 *     file_count   - Number of files (i.e. input splits)
 *     file_names   - Array of filenames
 *     mapper       - Function pointer to the map function
 *     reducer      - Function pointer to the reduce function
 *     num_workers  - Number of threads in the thread pool
 *     num_parts    - Number of partitions to be created
 */
void MR_Run(unsigned int file_count, char **file_names, Mapper mapper,
            Reducer reducer, unsigned int num_workers, unsigned int num_parts) {
  // Initialize partitions
  partition_set.partitions = malloc(num_parts * sizeof(Partition *));
  for (unsigned int i = 0; i < num_parts; i++) {
    partition_set.partitions[i] = create_partition();
  }
  partition_set.size = num_parts;

  // Create thread pool
  ThreadPool_t *threadpool = ThreadPool_create(num_workers);

  qsort(file_names, file_count, sizeof(file_names[0]), filecomp);

  // MAP PHASE: Schedule mapper jobs for each input file
  for (unsigned int i = 0; i < file_count; i++) {
    Mapper_job *job = malloc(sizeof(Mapper_job));
    job->mapper = mapper;
    job->file_name = file_names[i];

    ThreadPool_add_job(threadpool, mapper_wrapper, get_job_size(file_names[i]),
                       job);
  }

  // Wait for all mapper jobs to complete
  ThreadPool_check(threadpool);

  qsort(partition_set.partitions, partition_set.size,
        sizeof(partition_set.partitions[0]), partitioncomp);

  // REDUCE PHASE: Schedule reducer jobs for each partition
  for (unsigned int i = 0; i < num_parts; i++) {
    Reducer_job *job = malloc(sizeof(Reducer_job));
    job->reducer = reducer;
    job->partition_idx = i;

    ThreadPool_add_job(threadpool, MR_Reduce, get_reducer_job_size(i), job);
  }

  // Wait for all reducer jobs to complete
  ThreadPool_check(threadpool);

  // Cleanup
  ThreadPool_destroy(threadpool);
  for (unsigned int i = 0; i < partition_set.size; i++) {
    destroy_partition(partition_set.partitions[i]);
  }
  free(partition_set.partitions);
}

/**
 * Hash a mapper's output to determine the partition that will hold it
 * Parameters:
 *     key           - Key of a specific map output
 *     num_partitions- Total number of partitions
 * Return:
 *     unsigned int  - Index of the partition
 */
unsigned int MR_Partitioner(char *key, unsigned int num_partitions) {
  unsigned long hash = 5381;
  int c;
  while ((c = *key++) != '\0')
    hash = ((hash << 5) + hash) + c;

  return hash % num_partitions;
}

/**
 * Write a specific map output, a <key, value> pair, to a partition
 * Parameters:
 *     key           - Key of the output
 *     value         - Value of the output
 */
void MR_Emit(char *key, char *value) {
  int index = MR_Partitioner(key, partition_set.size);
  assert(index < (partition_set.size));

  // Duplicate the strings to ensure they remain valid
  char *key_copy = strdup(key);
  char *value_copy = strdup(value);

  // Thread-safe insertion into the partition
  pthread_mutex_lock(&partition_set.partitions[index]->lock);
  add_kv_pair(partition_set.partitions[index], key_copy, value_copy);
  pthread_mutex_unlock(&partition_set.partitions[index]->lock);
}

/**
 * Run the reducer callback function for each <key, (list of values)>
 * retrieved from a partition
 * Parameters:
 *     threadarg     - Pointer to a hidden args object
 */
void MR_Reduce(void *threadarg) {
  Reducer_job *job = (Reducer_job *)threadarg;
  Kv_pair *curr_kv_pair =
      partition_set.partitions[job->partition_idx]->head_kv_pair;

  // Process each unique key in the partition
  while (curr_kv_pair != NULL) {
    // Make a copy of the key for the reducer to use
    char *key_copy = strdup(curr_kv_pair->key);

    job->reducer(key_copy, job->partition_idx);
    free(key_copy);

    // Move to the next key in the partition
    curr_kv_pair = partition_set.partitions[job->partition_idx]->head_kv_pair;
  }

  free(job);
}

/**
 * Get the next value of the given key in the partition
 * Parameters:
 *     key           - Key of the values being reduced
 *     partition_idx - Index of the partition containing this key
 * Return:
 *     char *        - Value of the next <key, value> pair if its key is the
 * current key NULL          - Otherwise
 */
char *MR_GetNext(char *key, unsigned int partition_idx) {
  return get_kv_pair(partition_set.partitions[partition_idx], key);
}
