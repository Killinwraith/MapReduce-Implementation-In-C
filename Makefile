# Makefile for MapReduce Project
# Compiler and flags
CC = gcc
CFLAGS = -Wall -Wextra -pthread -c
LDFLAGS = -pthread

# Object files
OBJS = threadpool.o mapreduce.o distwc.o

# Executable name
EXEC = wordcount

# Default target
all: $(EXEC)

# Compile threadpool.c to threadpool.o
threadpool.o: threadpool.c threadpool.h
	$(CC) $(CFLAGS) threadpool.c -o threadpool.o

# Compile mapreduce.c to mapreduce.o (depends on both headers)
mapreduce.o: mapreduce.c mapreduce.h threadpool.h
	$(CC) $(CFLAGS) mapreduce.c -o mapreduce.o

# Compile distwc.c to distwc.o (depends on mapreduce.h)
distwc.o: distwc.c mapreduce.h
	$(CC) $(CFLAGS) distwc.c -o distwc.o

# Link all object files into the executable
$(EXEC): $(OBJS)
	$(CC) $(OBJS) $(LDFLAGS) -o $(EXEC)

# Clean target - removes all object files and executable
clean:
	rm -f $(OBJS) $(EXEC)
	rm -rf *.dSYM

# Optional: Run target with sample input files
run: $(EXEC)
	./$(EXEC) testcase/sample1.txt testcase/sample2.txt

# Declare phony targets (targets that don't create files with the same name)
.PHONY: all clean run
