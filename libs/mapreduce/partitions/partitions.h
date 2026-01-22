#ifndef PARTITIONS_H
#define PARTITIONS_H
#include <pthread.h>

/**
 * Key-Value Pair Node
 * Represents a single key-value pair in a partition's linked list.
 */
typedef struct Kv_pair {
  char *key;
  char *value;

  struct Kv_pair *next;
} Kv_pair;

/**
 * Partition Structure
 * Represents a single partition that holds key-value pairs emitted by mappers.
 * Partitions are determined by hashing keys, and each partition is processed
 * by exactly one reducer. The linked list maintains keys in sorted order.
 */
typedef struct Partition {
  Kv_pair *head_kv_pair;
  long size;
  pthread_mutex_t lock;
} Partition;

/**
 * Create a new partition structure
 * Initializes an empty partition with a mutex for thread-safe access.
 * Parameters:
 *     None
 * Return:
 *     Partition* - Pointer to the newly created partition
 */
Partition *create_partition();

/**
 * Add a key-value pair to a partition in sorted order by key
 * Keys are maintained in ascending alphabetical order within the partition.
 * Parameters:
 *     partition - Pointer to the partition
 *     key       - Pointer to the key string
 *     value     - Pointer to the value string
 * Return:
 *     void
 */
void add_kv_pair(Partition *partition, char *key, char *value);

/**
 * Retrieve and remove the first key-value pair matching the given key
 * Searches the partition for the key, removes it, and returns its value.
 * Parameters:
 *     partition - Pointer to the partition
 *     key       - Key string to search for
 * Return:
 *     char* - Pointer to the value string, or NULL if key not found
 */
char *get_kv_pair(Partition *partition, char *key);

/**
 * Destroy a partition and free all its resources
 * Frees all key-value pairs and the partition structure itself.
 * Parameters:
 *     partition - Pointer to the partition to destroy
 * Return:
 *     void
 */
void destroy_partition(Partition *partition);

#endif
