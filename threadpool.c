#include "threadpool.h"
#include <stdlib.h>
#include <pthread.h>

static void *ThreadPool_run_internal(void *arg);

/**
 * C style constructor for creating a new ThreadPool object
 * Parameters:
 *     num - Number of threads to create
 * Return:
 *     ThreadPool_t* - Pointer to the newly created ThreadPool object
 */
ThreadPool_t *ThreadPool_create(unsigned int num)
{

    if (num == 0)
        num = 2;

    ThreadPool_t *threadPool; // basically right now "work" holds the address of the new ThreadPool_t object. work is a pointer for ThreadPool_t

    threadPool = malloc(sizeof(ThreadPool_t));
    if (!threadPool)
        return NULL;

    threadPool->threads = malloc(sizeof(pthread_t) * num);
    if (!threadPool->threads)
    {
        free(threadPool);
        return NULL;
    }

    threadPool->threadPoolSize = num;
    threadPool->jobs.head = NULL;
    threadPool->jobs.size = 0;
    threadPool->activeJobs = 0;
    threadPool->stop = false;

    pthread_mutex_init(&(threadPool->work_mutex), NULL);
    pthread_cond_init(&(threadPool->work_cond), NULL);
    pthread_cond_init(&(threadPool->working_cond), NULL);

    for (unsigned int i = 0; i < num; i++)
    {
        pthread_create(&(threadPool->threads[i]), NULL, ThreadPool_run_internal, threadPool);
    }

    return threadPool;
}

/**
 * C style destructor to destroy a ThreadPool object
 * Parameters:
 *     tp - Pointer to the ThreadPool object to be destroyed
 */
void ThreadPool_destroy(ThreadPool_t *tp)
{

    if (tp == NULL)
        return;

    pthread_mutex_lock(&tp->work_mutex);
    tp->stop = true;

    pthread_cond_broadcast(&tp->work_cond);
    pthread_mutex_unlock(&tp->work_mutex);

    for (unsigned int i = 0; i < tp->threadPoolSize; i++)
    {
        pthread_join(tp->threads[i], NULL);
    }

    free(tp->threads);
    tp->threads = NULL;

    ThreadPool_job_t *job = tp->jobs.head;
    while (job)
    {
        ThreadPool_job_t *cur = job;
        job = job->next;
        free(cur);
    }
    tp->jobs.size = 0;
    tp->jobs.head = NULL;

    pthread_mutex_destroy(&tp->work_mutex);
    pthread_cond_destroy(&tp->work_cond);
    pthread_cond_destroy(&tp->working_cond);

    free(tp);
}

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
bool ThreadPool_add_job(ThreadPool_t *tp, thread_func_t func, void *arg)
{

    if (tp == NULL || func == NULL)
        return false;

    // Allocate memory for the new job
    ThreadPool_job_t *newJob = malloc(sizeof(ThreadPool_job_t));
    if (newJob == NULL)
        return false;

    newJob->func = func;
    newJob->arg = arg;
    newJob->next = NULL;

    // Lock the job queue before modifying it
    pthread_mutex_lock(&tp->work_mutex);

    // Add job to the queue
    if (tp->jobs.head == NULL)
    {
        tp->jobs.head = newJob; // first job in the queue
    }
    else
    {
        // Find the last job and add the new job after it.
        ThreadPool_job_t *current = tp->jobs.head;
        while (current->next != NULL)
            current = current->next;
        current->next = newJob;
    }

    tp->jobs.size++;

    // Signal one waiting thread that a new job is available
    // Basically This allows us to wake up ONE threasd/worker
    pthread_cond_signal(&tp->work_cond);
    pthread_mutex_unlock(&tp->work_mutex);

    return true;
}

/**
 * Get a job from the job queue of the ThreadPool object
 * Parameters:
 *     tp - Pointer to the ThreadPool object
 * Return:
 *     ThreadPool_job_t* - Next job to run
 */
ThreadPool_job_t *ThreadPool_get_job(ThreadPool_t *tp)
{

    if (tp == NULL)
        return NULL;

    // Lock the job queue before modifying it
    pthread_mutex_lock(&tp->work_mutex);

    ThreadPool_job_t *job;
    job = tp->jobs.head;

    if (job)
    {
        tp->jobs.head = job->next;
        if (tp->jobs.size > 0)
            tp->jobs.size--;
        job->next = NULL; /* detach */
    }

    // Unlock the job que once a Job is retrieved
    pthread_mutex_unlock(&tp->work_mutex);

    return job;
}

/**
 * ThreadPool_run_internal
 * ----------------------
 * Wrapper to call Thread_run() with the correct type.
 */
static void *ThreadPool_run_internal(void *arg)
{
    ThreadPool_t *tp = (ThreadPool_t *)arg;
    return Thread_run(tp);
}

/**
 * Start routine of each thread in the ThreadPool Object
 * In a loop, check the job queue, get a job (if any) and run it
 * Parameters:
 *     tp - Pointer to the ThreadPool object containing this thread
 */
void *Thread_run(ThreadPool_t *tp)
{

    if (!tp)
        return NULL;

    while (1)
    {

        pthread_mutex_lock(&tp->work_mutex);

        // Wait for a Job to enter the Job Queue
        while (tp->jobs.head == NULL && !tp->stop)
        {
            pthread_cond_wait(&tp->work_cond, &tp->work_mutex);
        }

        if (tp->stop)
        {
            pthread_mutex_unlock(&tp->work_mutex);
            break;
        }

        // get the first job in the Queue
        ThreadPool_job_t *job = tp->jobs.head;
        // update the next job as the top/head of queue
        if (job)
        {
            tp->jobs.head = job->next;
            if (tp->jobs.size > 0)
                tp->jobs.size--;
            tp->activeJobs++;
            job->next = NULL; /* detach before unlocking */
        }

        pthread_mutex_unlock(&tp->work_mutex);

        if (job)
        {
            // run the passed Function
            job->func(job->arg);
            free(job);

            pthread_mutex_lock(&tp->work_mutex);

            tp->activeJobs--;
            // if no jobs queued and no active jobs, signal that pool is idle
            if (!tp->stop && tp->jobs.head == NULL && tp->activeJobs == 0)
            {
                pthread_cond_signal(&tp->working_cond);
            }

            pthread_mutex_unlock(&tp->work_mutex);
        }
    }
    return NULL;
}

/**
 * Ensure that all threads are idle and the job queue is empty before returning
 * Parameters:
 *     tp - Pointer to the ThreadPool object
 */
void ThreadPool_check(ThreadPool_t *tp)
{

    if (!tp)
        return;

    // Lock Pool before accessing the jobs
    pthread_mutex_lock(&tp->work_mutex);

    while (tp->jobs.head != NULL || tp->activeJobs > 0)
        pthread_cond_wait(&tp->working_cond, &tp->work_mutex);

    pthread_mutex_unlock(&tp->work_mutex);
}
