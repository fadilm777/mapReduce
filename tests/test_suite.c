#include "../libs/mapreduce/mapreduce.h"
#include "../libs/threadpool/threadpool.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

// ANSI color codes for output
#define GREEN "\033[0;32m"
#define RED "\033[0;31m"
#define YELLOW "\033[0;33m"
#define RESET "\033[0m"

// Test counters
static int tests_passed = 0;
static int tests_failed = 0;

// Helper macros
#define TEST_START(name) printf("\n" YELLOW "Testing: %s" RESET "\n", name)
#define TEST_PASS(msg)                                                         \
  do {                                                                         \
    printf(GREEN "✓ PASS: %s" RESET "\n", msg);                                \
    tests_passed++;                                                            \
  } while (0)
#define TEST_FAIL(msg)                                                         \
  do {                                                                         \
    printf(RED "✗ FAIL: %s" RESET "\n", msg);                                  \
    tests_failed++;                                                            \
  } while (0)
#define ASSERT_TRUE(cond, msg)                                                 \
  if (cond)                                                                    \
    TEST_PASS(msg);                                                            \
  else                                                                         \
    TEST_FAIL(msg)
#define ASSERT_EQUAL(a, b, msg)                                                \
  if ((a) == (b))                                                              \
    TEST_PASS(msg);                                                            \
  else {                                                                       \
    printf("  Expected: %d, Got: %d\n", (int)(b), (int)(a));                   \
    TEST_FAIL(msg);                                                            \
  }

// THREADPOOL TESTS

// Global counter for basic job execution test
static pthread_mutex_t counter_lock = PTHREAD_MUTEX_INITIALIZER;
static int job_counter = 0;

void simple_job(void *arg) {
  int *value = (int *)arg;
  pthread_mutex_lock(&counter_lock);
  job_counter += *value;
  pthread_mutex_unlock(&counter_lock);
  free(arg);
}

void test_threadpool_create_destroy() {
  TEST_START("ThreadPool Create/Destroy");

  ThreadPool_t *tp = ThreadPool_create(4);
  ASSERT_TRUE(tp != NULL, "ThreadPool created successfully");
  ASSERT_EQUAL(tp->thread_num, 4, "Correct number of threads");

  ThreadPool_destroy(tp);
  TEST_PASS("ThreadPool destroyed successfully");
}

void test_threadpool_simple_jobs() {
  TEST_START("ThreadPool Simple Job Execution");

  job_counter = 0;
  ThreadPool_t *tp = ThreadPool_create(4);

  // Add 10 jobs that increment counter
  for (int i = 0; i < 10; i++) {
    int *val = malloc(sizeof(int));
    *val = 1;
    ThreadPool_add_job(tp, simple_job, 1, val);
  }

  ThreadPool_check(tp);
  ASSERT_EQUAL(job_counter, 10, "All jobs executed correctly");

  ThreadPool_destroy(tp);
}

void sleep_job(void *arg) {
  int ms = *(int *)arg;
  usleep(ms * 1000);
  free(arg);
}

void test_threadpool_concurrent_execution() {
  TEST_START("ThreadPool Concurrent Execution");

  ThreadPool_t *tp = ThreadPool_create(4);

  // Add jobs that sleep for 100ms each
  for (int i = 0; i < 8; i++) {
    int *ms = malloc(sizeof(int));
    *ms = 100;
    ThreadPool_add_job(tp, sleep_job, 1, ms);
  }

  struct timespec start, end;
  clock_gettime(CLOCK_MONOTONIC, &start);

  ThreadPool_check(tp);

  clock_gettime(CLOCK_MONOTONIC, &end);
  long elapsed_ms = (end.tv_sec - start.tv_sec) * 1000 +
                    (end.tv_nsec - start.tv_nsec) / 1000000;

  // With 4 threads and 8 jobs of 100ms each, should take ~200ms (not 800ms)
  ASSERT_TRUE(elapsed_ms < 400,
              "Jobs executed concurrently (not sequentially)");
  printf("  Elapsed time: %ld ms\n", elapsed_ms);

  ThreadPool_destroy(tp);
}

void priority_job(void *arg) {
  int *order = (int *)arg;
  pthread_mutex_lock(&counter_lock);
  job_counter++;
  if (job_counter == 1) {
    // First job should be size 1 (highest priority for small jobs)
    ASSERT_TRUE(*order == 1, "Priority queue: smallest job executed first");
  }
  pthread_mutex_unlock(&counter_lock);
  free(arg);
}

void test_threadpool_priority_queue() {
  TEST_START("ThreadPool Priority Queue (Job Size Ordering)");

  job_counter = 0;
  ThreadPool_t *tp = ThreadPool_create(1); // Single thread to test ordering

  // Add jobs with different sizes (smaller should go first)
  for (int i = 5; i > 0; i--) {
    int *order = malloc(sizeof(int));
    *order = i;
    ThreadPool_add_job(tp, priority_job, i, order);
  }

  ThreadPool_check(tp);
  ThreadPool_destroy(tp);
}

void test_threadpool_many_jobs() {
  TEST_START("ThreadPool Many Jobs (Stress Test)");

  job_counter = 0;
  ThreadPool_t *tp = ThreadPool_create(8);

  int num_jobs = 1000;
  for (int i = 0; i < num_jobs; i++) {
    int *val = malloc(sizeof(int));
    *val = 1;
    ThreadPool_add_job(tp, simple_job, 1, val);
  }

  ThreadPool_check(tp);
  ASSERT_EQUAL(job_counter, num_jobs, "All 1000 jobs executed");

  ThreadPool_destroy(tp);
}

// MAPREDUCE TESTS

// Test 1: Simple Word Count
void wordcount_mapper(char *filename) {
  FILE *fp = fopen(filename, "r");
  if (!fp)
    return;

  char *line = NULL;
  size_t size = 0;
  while (getline(&line, &size, fp) != -1) {
    char *token, *dummy = line;
    while ((token = strsep(&dummy, " \t\n\r")) != NULL) {
      if (strlen(token) > 0) {
        MR_Emit(strdup(token), strdup("1"));
      }
    }
  }
  free(line);
  fclose(fp);
}

void wordcount_reducer(char *key, unsigned int partition_idx) {
  int count = 0;
  char *value;
  while ((value = MR_GetNext(key, partition_idx)) != NULL) {
    count++;
    free(value);
  }

  char filename[100];
  sprintf(filename, "test_wc_%d.txt", partition_idx);
  FILE *fp = fopen(filename, "a");
  fprintf(fp, "%s %d\n", key, count);
  fclose(fp);
}

void create_test_file(const char *filename, const char *content) {
  FILE *fp = fopen(filename, "w");
  if (fp) {
    fprintf(fp, "%s", content);
    fclose(fp);
  }
}

void test_mapreduce_simple_wordcount() {
  TEST_START("MapReduce Simple Word Count");

  // Create test files
  create_test_file("test_mr1.txt", "hello world\nhello mapreduce\n");
  create_test_file("test_mr2.txt", "world mapreduce\nmapreduce test\n");

  char *files[] = {"test_mr1.txt", "test_mr2.txt"};

  // Clean up any previous results
  for (int i = 0; i < 10; i++) {
    char fname[100];
    sprintf(fname, "test_wc_%d.txt", i);
    remove(fname);
  }

  MR_Run(2, files, wordcount_mapper, wordcount_reducer, 2, 10);

  // Verify results - combine all partition files
  int hello_count = 0, world_count = 0, mapreduce_count = 0;
  for (int i = 0; i < 10; i++) {
    char fname[100];
    sprintf(fname, "test_wc_%d.txt", i);
    FILE *fp = fopen(fname, "r");
    if (fp) {
      char word[100];
      int count;
      while (fscanf(fp, "%s %d", word, &count) == 2) {
        if (strcmp(word, "hello") == 0)
          hello_count = count;
        if (strcmp(word, "world") == 0)
          world_count = count;
        if (strcmp(word, "mapreduce") == 0)
          mapreduce_count = count;
      }
      fclose(fp);
      remove(fname);
    }
  }

  ASSERT_EQUAL(hello_count, 2, "Word 'hello' counted correctly");
  ASSERT_EQUAL(world_count, 2, "Word 'world' counted correctly");
  ASSERT_EQUAL(mapreduce_count, 3, "Word 'mapreduce' counted correctly");

  remove("test_mr1.txt");
  remove("test_mr2.txt");
}

// Test 2: Character Count
void charcount_mapper(char *filename) {
  FILE *fp = fopen(filename, "r");
  if (!fp)
    return;

  int c;
  while ((c = fgetc(fp)) != EOF) {
    if (c != '\n' && c != ' ') {
      char *key = malloc(2);
      key[0] = c;
      key[1] = '\0';
      MR_Emit(key, strdup("1"));
    }
  }
  fclose(fp);
}

void charcount_reducer(char *key, unsigned int partition_idx) {
  int count = 0;
  char *value;
  while ((value = MR_GetNext(key, partition_idx)) != NULL) {
    count++;
    free(value);
  }

  char filename[100];
  sprintf(filename, "test_cc_%d.txt", partition_idx);
  FILE *fp = fopen(filename, "a");
  fprintf(fp, "%s %d\n", key, count);
  fclose(fp);
}

void test_mapreduce_charcount() {
  TEST_START("MapReduce Character Count");

  create_test_file("test_cc_input.txt", "aaa bbb ccc");

  char *files[] = {"test_cc_input.txt"};

  // Clean up previous results
  for (int i = 0; i < 5; i++) {
    char fname[100];
    sprintf(fname, "test_cc_%d.txt", i);
    remove(fname);
  }

  MR_Run(1, files, charcount_mapper, charcount_reducer, 2, 5);

  // Verify results
  int a_count = 0, b_count = 0, c_count = 0;
  for (int i = 0; i < 5; i++) {
    char fname[100];
    sprintf(fname, "test_cc_%d.txt", i);
    FILE *fp = fopen(fname, "r");
    if (fp) {
      char ch[2];
      int count;
      while (fscanf(fp, "%s %d", ch, &count) == 2) {
        if (strcmp(ch, "a") == 0)
          a_count = count;
        if (strcmp(ch, "b") == 0)
          b_count = count;
        if (strcmp(ch, "c") == 0)
          c_count = count;
      }
      fclose(fp);
      remove(fname);
    }
  }

  ASSERT_EQUAL(a_count, 3, "Character 'a' counted correctly");
  ASSERT_EQUAL(b_count, 3, "Character 'b' counted correctly");
  ASSERT_EQUAL(c_count, 3, "Character 'c' counted correctly");

  remove("test_cc_input.txt");
}

// Test 3: Multiple files with many workers
void test_mapreduce_many_files() {
  TEST_START("MapReduce Multiple Files");

  // Create 10 test files
  char *files[10];
  for (int i = 0; i < 10; i++) {
    files[i] = malloc(50);
    sprintf(files[i], "test_mf_%d.txt", i);
    create_test_file(files[i], "test word test");
  }

  // Clean up previous results
  for (int i = 0; i < 10; i++) {
    char fname[100];
    sprintf(fname, "test_wc_%d.txt", i);
    remove(fname);
  }

  MR_Run(10, files, wordcount_mapper, wordcount_reducer, 4, 10);

  // Verify - should have 20 occurrences of "test" and 10 of "word"
  int test_count = 0, word_count = 0;
  for (int i = 0; i < 10; i++) {
    char fname[100];
    sprintf(fname, "test_wc_%d.txt", i);
    FILE *fp = fopen(fname, "r");
    if (fp) {
      char w[100];
      int count;
      while (fscanf(fp, "%s %d", w, &count) == 2) {
        if (strcmp(w, "test") == 0)
          test_count = count;
        if (strcmp(w, "word") == 0)
          word_count = count;
      }
      fclose(fp);
      remove(fname);
    }
  }

  ASSERT_EQUAL(test_count, 20, "Word 'test' counted across all files");
  ASSERT_EQUAL(word_count, 10, "Word 'word' counted across all files");

  // Cleanup
  for (int i = 0; i < 10; i++) {
    remove(files[i]);
    free(files[i]);
  }
}

// Test 4: Partitioner distribution
void test_mapreduce_partitioner() {
  TEST_START("MapReduce Partitioner Distribution");

  // Test that same keys go to same partition
  unsigned int p1 = MR_Partitioner("hello", 10);
  unsigned int p2 = MR_Partitioner("hello", 10);
  ASSERT_EQUAL(p1, p2, "Same key hashes to same partition");

  // Test that partition is within bounds
  for (int i = 0; i < 100; i++) {
    char key[20];
    sprintf(key, "key%d", i);
    unsigned int p = MR_Partitioner(key, 10);
    ASSERT_TRUE(p < 10, "Partition index within bounds");
  }
}

// Test 5: Empty file handling
void test_mapreduce_empty_file() {
  TEST_START("MapReduce Empty File Handling");

  create_test_file("test_empty.txt", "");
  char *files[] = {"test_empty.txt"};

  for (int i = 0; i < 5; i++) {
    char fname[100];
    sprintf(fname, "test_wc_%d.txt", i);
    remove(fname);
  }

  MR_Run(1, files, wordcount_mapper, wordcount_reducer, 2, 5);

  // Verify no crashes and no output files created
  int files_created = 0;
  for (int i = 0; i < 5; i++) {
    char fname[100];
    sprintf(fname, "test_wc_%d.txt", i);
    FILE *fp = fopen(fname, "r");
    if (fp) {
      files_created++;
      fclose(fp);
      remove(fname);
    }
  }

  ASSERT_EQUAL(files_created, 0, "No output for empty input file");
  remove("test_empty.txt");
}

// =============================================================================
// MAIN TEST RUNNER
// =============================================================================

int main() {
  printf("\n");
  printf("====================================================================="
         "========\n");
  printf("  ThreadPool and MapReduce Test Suite\n");
  printf("====================================================================="
         "========\n");

  // ThreadPool Tests
  printf("\n--- ThreadPool Tests ---\n");
  test_threadpool_create_destroy();
  test_threadpool_simple_jobs();
  test_threadpool_concurrent_execution();
  test_threadpool_priority_queue();
  test_threadpool_many_jobs();

  // MapReduce Tests
  printf("\n--- MapReduce Tests ---\n");
  test_mapreduce_partitioner();
  test_mapreduce_simple_wordcount();
  test_mapreduce_charcount();
  test_mapreduce_many_files();
  test_mapreduce_empty_file();

  // Summary
  printf("\n");
  printf("====================================================================="
         "========\n");
  printf("  Test Summary\n");
  printf("====================================================================="
         "========\n");
  printf(GREEN "  Passed: %d\n" RESET, tests_passed);
  if (tests_failed > 0) {
    printf(RED "  Failed: %d\n" RESET, tests_failed);
  } else {
    printf("  Failed: %d\n", tests_failed);
  }
  printf("  Total:  %d\n", tests_passed + tests_failed);
  printf("====================================================================="
         "========\n\n");

  return tests_failed > 0 ? 1 : 0;
}
