#include <stdio.h>
#include <stdlib.h>
#include <unistd.h> // for sleep()
#include <pthread.h>
#include "threadpool.h" // Make sure this header defines ThreadPool_t and function prototypes

// Function to simulate a job
void test_job(void *arg)
{
    int jobId = *(int *)arg;
    printf("Thread %lu executing job %d\n", (unsigned long)pthread_self(), jobId);
    // Simulate some work
    usleep(100000 + (rand() % 200000)); // 0.1s–0.3s
    printf("Thread %lu finished job %d\n", (unsigned long)pthread_self(), jobId);
}

// Main test case
int main(void)
{
    printf("=== ThreadPool Test Start ===\n");

    // Step 1: Create the thread pool
    ThreadPool_t *pool = ThreadPool_create(4); // 4 worker threads
    if (!pool)
    {
        fprintf(stderr, "Failed to create thread pool\n");
        return EXIT_FAILURE;
    }
    printf("Thread pool created with %u threads.\n", pool->threadPoolSize);

    // Step 2: Add multiple jobs
    const int JOB_COUNT = 10;
    int *jobArgs = malloc(sizeof(int) * JOB_COUNT);

    for (int i = 0; i < JOB_COUNT; i++)
    {
        jobArgs[i] = i + 1;
        if (!ThreadPool_add_job(pool, test_job, &jobArgs[i]))
        {
            fprintf(stderr, "Failed to add job %d\n", i + 1);
        }
        else
        {
            printf("Added job %d to the pool.\n", i + 1);
        }
    }

    // Step 3: Wait for all jobs to complete
    printf("Waiting for all jobs to finish...\n");
    ThreadPool_check(pool);
    printf("All jobs completed.\n");

    // Step 4: Destroy the thread pool
    ThreadPool_destroy(pool);
    printf("Thread pool destroyed.\n");

    free(jobArgs);

    printf("=== ThreadPool Test End ===\n");
    return EXIT_SUCCESS;
}
