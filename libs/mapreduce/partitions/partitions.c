#include "partitions.h"
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

/**
 * Create a new key-value pair node
 * Parameters:
 *     key   - Pointer to the key string
 *     value - Pointer to the value string
 * Return:
 *     Kv_pair* - Pointer to the newly created key-value pair
 */
Kv_pair *create_kv_pair(char *key, char *value) {
  Kv_pair *kv_pair = malloc(sizeof(Kv_pair));
  kv_pair->key = key;
  kv_pair->value = value;
  kv_pair->next = NULL;

  return kv_pair;
}

/**
 * Destroy a partition and free all its resources
 * Frees all key-value pairs and the partition structure itself.
 * Parameters:
 *     partition - Pointer to the partition to destroy
 * Return:
 *     void
 */
void destroy_partition(Partition *partition) {
  if (!partition)
    return;

  // Free any remaining KV pairs (in case reducer didn't consume all)
  Kv_pair *current = partition->head_kv_pair;
  while (current != NULL) {
    Kv_pair *next = current->next;
    free(current->key);
    free(current->value);
    free(current);
    current = next;
  }
  pthread_mutex_destroy(&partition->lock);
  free(partition);
}

/**
 * Create a new partition structure
 * Initializes an empty partition with a mutex for thread-safe access.
 * Parameters:
 *     None
 * Return:
 *     Partition* - Pointer to the newly created partition
 */
Partition *create_partition() {
  Partition *partition = malloc(sizeof(Partition));
  partition->head_kv_pair = NULL;
  partition->size = 0;
  pthread_mutex_init(&partition->lock, NULL);

  return partition;
}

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
void add_kv_pair(Partition *partition, char *key, char *value) {
  Kv_pair *kv_pair = create_kv_pair(key, value);

  // Special case: insert at head if partition is empty or key comes before head
  if (partition->head_kv_pair == NULL ||
      strcmp((partition->head_kv_pair)->key, key) >= 0) {
    kv_pair->next = partition->head_kv_pair;
    partition->head_kv_pair = kv_pair;
    (partition->size)++;
    return;
  }

  // Traverse the queue till insertion point is found
  Kv_pair *current = partition->head_kv_pair;
  while (current->next != NULL &&
         strcmp(current->next->key, kv_pair->key) <= 0) {
    current = current->next;
  }

  // Insert after insertion point
  kv_pair->next = current->next;
  current->next = kv_pair;
  (partition->size)++;
}

/**
 * Retrieve and remove the first key-value pair matching the given key
 * Searches the partition for the key, removes it, and returns its value.
 * Parameters:
 *     partition - Pointer to the partition
 *     key       - Key string to search for
 * Return:
 *     char* - Pointer to the value string, or NULL if key not found
 */
char *get_kv_pair(Partition *partition, char *key) {
  Kv_pair *temp = NULL;

  if (partition->head_kv_pair != NULL) {
    Kv_pair *current = partition->head_kv_pair;

    // Check if the head node matches
    if (strcmp(current->key, key) == 0) {
      temp = current->next;
      char *value = current->value;
      free(current->key);
      free(current);
      partition->head_kv_pair = temp;

      (partition->size)--;
      return value;
    }

    // Search through the rest of the list
    while (current != NULL && current->next != NULL) {
      if (strcmp(current->next->key, key) == 0) {
        temp = current->next;
        current->next = temp->next;
        char *value = temp->value;
        free(temp->key);
        free(temp);

        (partition->size)--;
        return value;
      }
      current = current->next;
    }
  }

  return NULL; // Key not found
}
