# Compiler and flags
CC = gcc
CFLAGS = -Wall -Wextra -pthread -I. -Ilibs/threadpool -Ilibs/mapreduce
LDFLAGS = -pthread

# Directories
THREADPOOL_DIR = libs/threadpool
MAPREDUCE_DIR = libs/mapreduce
JOBS_DIR = $(THREADPOOL_DIR)/jobs
PARTITIONS_DIR = $(MAPREDUCE_DIR)/partitions

# Object files
OBJS = threadpool.o jobs.o mapreduce.o partitions.o distwc.o

# Executable
TARGET = wordcount

# Default target
all: $(TARGET)

# threadpool.o
threadpool.o: $(THREADPOOL_DIR)/threadpool.c $(THREADPOOL_DIR)/threadpool.h $(JOBS_DIR)/jobs.h
	$(CC) $(CFLAGS) -c $(THREADPOOL_DIR)/threadpool.c -o threadpool.o

# mapreduce.o
mapreduce.o: $(MAPREDUCE_DIR)/mapreduce.c $(MAPREDUCE_DIR)/mapreduce.h $(PARTITIONS_DIR)/partitions.h $(THREADPOOL_DIR)/threadpool.h
	$(CC) $(CFLAGS) -c $(MAPREDUCE_DIR)/mapreduce.c -o mapreduce.o

# distwc.o
distwc.o: distwc.c $(MAPREDUCE_DIR)/mapreduce.h
	$(CC) $(CFLAGS) -c distwc.c -o distwc.o

# wordcount executable
wordcount: $(OBJS)
	$(CC) $(CFLAGS) $(OBJS) -o $(TARGET) $(LDFLAGS)

# clean target
clean:
	rm -f $(OBJS) $(TARGET)

# Additional helper targets

# jobs.o (dependency for threadpool)
jobs.o: $(JOBS_DIR)/jobs.c $(JOBS_DIR)/jobs.h
	$(CC) $(CFLAGS) -c $(JOBS_DIR)/jobs.c -o jobs.o

# partitions.o (dependency for mapreduce)
partitions.o: $(PARTITIONS_DIR)/partitions.c $(PARTITIONS_DIR)/partitions.h
	$(CC) $(CFLAGS) -c $(PARTITIONS_DIR)/partitions.c -o partitions.o

# Utility targets

# Rebuild everything from scratch
rebuild: clean all

# Help target
help:
	@echo "Available targets:"
	@echo "  all         - Build the wordcount executable (default)"
	@echo "  threadpool.o- Compile threadpool.c"
	@echo "  mapreduce.o - Compile mapreduce.c"
	@echo "  distwc.o    - Compile distwc.c"
	@echo "  wordcount   - Link all object files to create executable"
	@echo "  clean       - Remove object files and executable"
	@echo "  rebuild     - Clean and rebuild everything"
	@echo "  help        - Show this help message"

# Phony targets (not actual files)
.PHONY: all clean rebuild help
