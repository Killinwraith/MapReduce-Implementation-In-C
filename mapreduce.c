#include "mapreduce.h"
#include "threadpool.h"
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/stat.h>
#include <errno.h>
#include <stdint.h>

typedef struct KeyValuePairs_t
{
    char *key;
    char *value;
} KeyValuePairs_t;

typedef struct Partition_t
{
    unsigned int count;    // Numbers or pairs stored
    unsigned int capacity; // Allocated space for pairs
    KeyValuePairs_t *kv;   // List of Key-Value Pairs
    pthread_mutex_t lock;  // Protects writes during MR_EMIT write to a lock
    unsigned int cursor;   // Current index for MR_GetNext
} Partition_t;

typedef struct mapreduce_t
{
    ThreadPool_t *tp;        // Holds the ThreadPool Object
    Mapper mapper;           // The Map function given by a Users
    Reducer reducer;         // The Reduce function given by a Users//
    int num_partition;       // Num of partitions
    Partition_t *partitions; // Array of Partitions
} mapreduce_t;

// Global Object to allow MR_EMIT, MR_GetNext to access the shared State
mapreduce_t *master;

// Helper to retrieve file size
static off_t getFileSize(const char *fileName)
{
    struct stat st;
    if (stat(fileName, &st) != 0)
    {
        return -1;
    }
    return st.st_size;
}

// Helper Method to compare kv's
static int kv_compare(const void *a, const void *b)
{
    KeyValuePairs_t *kv1 = (KeyValuePairs_t *)a;
    KeyValuePairs_t *kv2 = (KeyValuePairs_t *)b;
    return strcmp(kv1->key, kv2->key);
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
void MR_Run(unsigned int file_count, char *file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts)
{
    const int INITIAL_CAPACITY = 16;

    // -------------------------------------------------------
    // MEMORY ALLOCATION Part
    // -------------------------------------------------------
    master = malloc(sizeof(mapreduce_t));
    if (!master)
        return;

    // Partitions
    master->num_partition = num_parts;
    master->partitions = calloc(num_parts, sizeof(Partition_t));
    if (!master->partitions)
    {
        free(master);
        master = NULL;
        return;
    }
    for (unsigned int i = 0; i < num_parts; i++)
    {
        master->partitions[i].count = 0;
        master->partitions[i].capacity = INITIAL_CAPACITY;
        master->partitions[i].kv = malloc(sizeof(KeyValuePairs_t) * INITIAL_CAPACITY);
        if (!master->partitions[i].kv)
        {
            // Clean up already allocated partitions
            for (unsigned int j = 0; j < i; j++)
            {
                pthread_mutex_destroy(&(master->partitions[j].lock));
                free(master->partitions[j].kv);
            }
            free(master->partitions);
            free(master);
            master = NULL;
            return;
        }
        pthread_mutex_init(&(master->partitions[i].lock), NULL);
        master->partitions[i].cursor = 0;
    }

    master->mapper = mapper;
    master->reducer = reducer;

    // -------------------------------------------------------
    // THREAD POOL CREATION
    // -------------------------------------------------------
    master->tp = ThreadPool_create(num_workers);
    if (!master->tp)
    {
        // Clean up partitions
        for (unsigned int i = 0; i < num_parts; i++)
        {
            pthread_mutex_destroy(&(master->partitions[i].lock));
            free(master->partitions[i].kv);
        }
        free(master->partitions);
        free(master);
        master = NULL;
        return;
    }

    // -------------------------------------------------------
    // MAP Part
    // - Ensure Job submission to thread pool queue is in
    //   SJF (Shortest Job First) order.
    // -------------------------------------------------------
    if (file_count > 0 && file_names != NULL)
    {
        // Create Arrays to hold Sizes and Index
        off_t *sizes = malloc(sizeof(off_t) * file_count);
        unsigned int *indexes = malloc(sizeof(unsigned int) * file_count);

        if (!sizes || !indexes)
        {
            free(sizes);
            free(indexes);
            // if allocating space fails --->> Continue with the input order
            for (unsigned int i = 0; i < file_count; i++)
            {
                ThreadPool_add_job(master->tp, (void (*)(void *))master->mapper, file_names[i]);
            }
        }
        else
        {
            // Save the fileSizes and index to their respective arrays
            for (unsigned int i = 0; i < file_count; i++)
            {
                indexes[i] = i;
                off_t fileSize = getFileSize(file_names[i]);
                if (fileSize < 0)
                    fileSize = 0;
                sizes[i] = fileSize;
            }

            // organize arrays in ascending order: smallest file size to biggest file size -> Only update the File Index order
            for (unsigned int i = 0; i < file_count; ++i)
            {
                for (unsigned int j = i + 1; j < file_count; ++j)
                {
                    if (sizes[indexes[j]] < sizes[indexes[i]])
                    {
                        unsigned int tmp = indexes[i];
                        indexes[i] = indexes[j];
                        indexes[j] = tmp;
                    }
                }
            }

            // Submit jobs to ThreadPool Queue in order of the Indexes
            for (unsigned int i = 0; i < file_count; ++i)
            {
                ThreadPool_add_job(master->tp, (void (*)(void *))master->mapper, file_names[indexes[i]]);
            }
        }
        free(sizes);
        free(indexes);
    }

    // Wait for All Mapper Jobs to complete
    ThreadPool_check(master->tp);

    // -------------------------------------------------------
    // REDUCE Part
    // -------------------------------------------------------

    for (unsigned int i = 0; i < (unsigned int)master->num_partition; ++i)
    {
        pthread_mutex_lock(&(master->partitions[i].lock));
        qsort(master->partitions[i].kv, master->partitions[i].count, sizeof(KeyValuePairs_t), kv_compare);
        pthread_mutex_unlock(&(master->partitions[i].lock));
    }

    // for (unsigned int i = 0; i < (unsigned int)master->num_partition; i++)
    //     printf("Partition %u has %u kv pairs\n", i, master->partitions[i].count);

    unsigned int *pidx = malloc(sizeof(unsigned int) * (unsigned int)master->num_partition);
    unsigned int *psize = malloc(sizeof(unsigned int) * (unsigned int)master->num_partition);

    if (!pidx || !psize)
    {
        free(pidx);
        free(psize);
        // if allocating space fails --->> Continue with the input order
        for (unsigned int i = 0; i < (unsigned int)master->num_partition; i++)
        {
            ThreadPool_add_job(master->tp, MR_Reduce, &master->partitions[i]);
        }
    }
    else
    {
        for (unsigned int i = 0; i < (unsigned int)master->num_partition; ++i)
        {
            pidx[i] = i;
            psize[i] = master->partitions[i].count;
        }

        for (unsigned int i = 0; i < (unsigned int)master->num_partition; ++i)
        {
            for (unsigned int j = i + 1; j < (unsigned int)master->num_partition; ++j)
            {
                if (psize[pidx[j]] < psize[pidx[i]])
                {
                    unsigned int tmp = pidx[i];
                    pidx[i] = pidx[j];
                    pidx[j] = tmp;
                }
            }
        }

        for (unsigned int i = 0; i < (unsigned int)master->num_partition; ++i)
        {
            ThreadPool_add_job(master->tp, MR_Reduce, &master->partitions[pidx[i]]);
        }
        free(pidx);
        free(psize);
    }

    // Wait for all reduce jobs to complete
    ThreadPool_check(master->tp);

    // -------------------------------------------------------
    // MEMORY DE-ALLOCATION Part
    // -------------------------------------------------------
    ThreadPool_destroy(master->tp);
    for (unsigned int i = 0; i < num_parts; i++)
    {
        Partition_t *p = &master->partitions[i];
        for (unsigned int j = 0; j < p->count; j++)
        {
            free(p->kv[j].key);
            free(p->kv[j].value);
        }
        free(p->kv);
        pthread_mutex_destroy(&p->lock);
    }
    free(master->partitions);
    free(master);
}

// Helper Method to expand the partition capacity.
static int expand_partition_capacity(Partition_t *p, unsigned int newCap)
{
    if (p->capacity >= newCap)
        return 0; // no need to do anything

    unsigned int target = p->capacity ? p->capacity : 8;
    while (target < newCap)
        target *= 2;
    KeyValuePairs_t *kv = realloc(p->kv, sizeof(KeyValuePairs_t) * target);
    if (!kv)
        return -1;
    p->kv = kv;
    p->capacity = target;
    return 0;
}

// static unsigned int partition_lower_boud(Partition_t *p, char *key)
// {
//     unsigned int low = 0;
//     unsigned int high = p->count;
//     while (low < high)
//     {
//         unsigned int middle = low + (high - low) / 2;
//         int cmp = strcmp(p->kv[middle].key, key);
//         if (cmp < 0)
//         {
//             // middle.key < key ===> go Right
//             low = middle + 1;
//         }
//         else
//         {
//             high = middle;
//         }
//     }
//     return low; // Position for inserting
// }

/**
 * Write a specific map output, a <key, value> pair, to a partition
 * Parameters:
 *     key           - Key of the output
 *     value         - Value of the output
 */
void MR_Emit(char *key, char *value)
{
    if (!master || !key || !value)
        return;

    // Get Partition Position value using MR_Partitioner
    unsigned int partitionPstnToSaveTo = MR_Partitioner(key, (unsigned int)master->num_partition);

    // Get the Given Partion at the position returned by MR_Partitioner
    Partition_t *p = &master->partitions[partitionPstnToSaveTo];

    // Lock Partition such that no other can access
    pthread_mutex_lock(&p->lock);

    // Exapnd memory allocation if required
    if (p->count >= p->capacity)
    {
        if (expand_partition_capacity(p, (unsigned int)(p->count + 1)) != 0)
        {
            pthread_mutex_unlock(&p->lock);
            return;
        }
    }

    // unsigned int pos = partition_lower_boud(p, key);
    // if (pos < p->count)
    // {
    //     // shift elements to make space
    //     memmove(&p->kv[pos + 1], &p->kv[pos], sizeof(KeyValuePairs_t) * (p->count - pos));
    // }

    // Need to ensure data is saved to partition in order
    char *keyDup = strdup(key);
    char *valueDup = strdup(value);
    if (!keyDup || !valueDup)
    {
        free(keyDup);
        free(valueDup);
        // if (pos < p->count)
        // {
        //     // shift elements to make space
        //     memmove(&p->kv[pos], &p->kv[pos + 1], sizeof(KeyValuePairs_t) * (p->count - pos));
        // }
        pthread_mutex_unlock(&p->lock);
        return;
    }

    // Allocate and save the Key/Value pair
    p->kv[p->count].key = keyDup;
    p->kv[p->count].value = valueDup;
    p->count++;

    // UnLock Partition such that others can access
    pthread_mutex_unlock(&p->lock);
}

/**
 * Hash a mapper's output to determine the partition that will hold it
 * Parameters:
 *     key           - Key of a specific map output
 *     num_partitions- Total number of partitions
 * Return:
 *     unsigned int  - Index of the partition
 */
unsigned int MR_Partitioner(char *key, unsigned int num_partitions)
{
    unsigned long hash = 5381;
    int c;
    const char *kp = key;
    while ((c = *kp++) != '\0')
        hash = ((hash << 5) + hash) + c; // hash * 33 + c

    return hash % num_partitions;
}

/**
 * Run the reducer callback function for each <key, (list of values)>
 * retrieved from a partition
 * Parameters:
 *     threadarg     - Pointer to a hidden args object
 */
void MR_Reduce(void *threadarg)
{
    Partition_t *partition = (Partition_t *)threadarg;

    pthread_mutex_lock(&(partition->lock));
    qsort(partition->kv, partition->count, sizeof(KeyValuePairs_t), kv_compare);
    pthread_mutex_unlock(&(partition->lock));

    unsigned int part_idx = (unsigned int)(partition - master->partitions);

    // Reset the Cursor
    partition->cursor = 0;

    // Iterate through the unique keys
    unsigned int i = 0;
    while (i < partition->count)
    {
        char *key = partition->kv[i].key;
        // set cursor to first occurence of this key:
        partition->cursor = i;

        master->reducer(key, part_idx);

        i++;
        // Advance i Past all entries with this key
        while (i < partition->count && strcmp(partition->kv[i].key, key) == 0)
            ++i;
    }
}

/**
 * Get the next value of the given key in the partition
 * Parameters:
 *     key           - Key of the values being reduced
 *     partition_idx - Index of the partition containing this key
 * Return:
 *     char *        - Value of the next <key, value> pair if its key is the current key
 *     NULL          - Otherwise
 */
char *MR_GetNext(char *key, unsigned int partition_idx)
{

    Partition_t *partition = &master->partitions[partition_idx];

    while (partition->cursor < partition->count)
    {
        KeyValuePairs_t *kv = &partition->kv[partition->cursor];
        if (strcmp(kv->key, key) == 0)
        {
            partition->cursor++;
            return strdup(kv->value); // User Must free the space...
        }
        else if (strcmp(kv->key, key) > 0)
        {
            // No MORE Entries for this key
            return NULL;
        }
        else
        {
            // kv->key < key
            partition->cursor++;
        }
    }

    return NULL;
}
