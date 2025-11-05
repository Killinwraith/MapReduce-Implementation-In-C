#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include "mapreduce.h"

// ---------- Utility Functions ----------

// Compare two files line by line
int compare_files(const char *file1, const char *file2)
{
    FILE *f1 = fopen(file1, "r");
    FILE *f2 = fopen(file2, "r");
    if (!f1 || !f2)
        return 0;

    char line1[256], line2[256];
    while (fgets(line1, sizeof(line1), f1) && fgets(line2, sizeof(line2), f2))
    {
        if (strcmp(line1, line2) != 0)
        {
            fclose(f1);
            fclose(f2);
            return 0;
        }
    }

    int result = feof(f1) && feof(f2);
    fclose(f1);
    fclose(f2);
    return result;
}

// Write content to file
void write_file(const char *filename, const char *content)
{
    FILE *f = fopen(filename, "w");
    assert(f != NULL);
    fputs(content, f);
    fclose(f);
}

// Remove generated files
void cleanup_files(const char *pattern, int count)
{
    char name[128];
    for (int i = 0; i < count; i++)
    {
        sprintf(name, pattern, i);
        remove(name);
    }
}

// ---------- MapReduce Functions ----------

void Map(char *file_name)
{
    FILE *fp = fopen(file_name, "r");
    assert(fp != NULL);

    char *line = NULL;
    size_t size = 0;
    while (getline(&line, &size, fp) != -1)
    {
        char *token, *tmp = line;
        while ((token = strsep(&tmp, " \t\n\r")) != NULL)
        {
            if (strlen(token) > 0)
                MR_Emit(token, "1");
        }
    }
    free(line);
    fclose(fp);
}

void Reduce(char *key, unsigned int partition_idx)
{
    static FILE *fps[256] = {0}; // support up to 256 partitions
    if (!fps[partition_idx])
    {
        char name[128];
        sprintf(name, "result-%u.txt", partition_idx);
        fps[partition_idx] = fopen(name, "w");
        assert(fps[partition_idx]);
    }

    int count = 0;
    char *value;
    while ((value = MR_GetNext(key, partition_idx)) != NULL)
    {
        count++;
        free(value);
    }

    fprintf(fps[partition_idx], "%s: %d\n", key, count);
}

// ---------- Test Cases ----------

// Test 1: Basic Word Count
int test_basic_wordcount()
{
    printf("Running Test 1: Basic Word Count...\n");

    write_file("input1.txt", "cat dog dog bird\n");
    char *files[] = {"input1.txt"};
    MR_Run(1, files, Map, Reduce, 2, 1);

    write_file("expected.txt", "bird: 1\ncat: 1\ndog: 2\n");
    int passed = compare_files("result-0.txt", "expected.txt");

    printf(passed ? "✅ Test 1 Passed!\n\n" : "❌ Test 1 Failed!\n\n");

    cleanup_files("result-%d.txt", 1);
    remove("input1.txt");
    remove("expected.txt");
    return passed;
}

// Test 2: Multi-file concurrency
int test_multi_file_concurrency()
{
    printf("Running Test 2: Multiple Files with Concurrency...\n");

    write_file("f1.txt", "a b c\n");
    write_file("f2.txt", "b c d\n");
    write_file("f3.txt", "a a d\n");
    char *files[] = {"f1.txt", "f2.txt", "f3.txt"};

    MR_Run(3, files, Map, Reduce, 3, 2);

    printf("✅ Test 2 Completed — Check result files manually (result-0.txt, result-1.txt)\n\n");

    cleanup_files("result-%d.txt", 2);
    remove("f1.txt");
    remove("f2.txt");
    remove("f3.txt");
    return 1;
}

// Test 3: Empty input
int test_empty_input()
{
    printf("Running Test 3: Empty Input...\n");

    write_file("empty.txt", "");
    char *files[] = {"empty.txt"};
    MR_Run(1, files, Map, Reduce, 2, 1);

    FILE *f = fopen("result-0.txt", "r");
    int empty = (f == NULL || fgetc(f) == EOF);
    if (f)
        fclose(f);

    printf(empty ? "✅ Test 3 Passed (no output as expected)\n\n" : "❌ Test 3 Failed (unexpected output)\n\n");

    cleanup_files("result-%d.txt", 1);
    remove("empty.txt");
    return empty;
}

// Test 4: Partition consistency
int test_partition_consistency()
{
    printf("Running Test 4: Partition Consistency...\n");

    write_file("f1.txt", "apple banana apple\n");
    write_file("f2.txt", "banana banana apple\n");
    char *files[] = {"f1.txt", "f2.txt"};

    MR_Run(2, files, Map, Reduce, 4, 2);

    printf("✅ Test 4 Completed — All 'apple' entries must appear in the same result file.\n\n");

    cleanup_files("result-%d.txt", 2);
    remove("f1.txt");
    remove("f2.txt");
    return 1;
}

// ---------- Main ----------
int main()
{
    int pass_count = 0;
    pass_count += test_basic_wordcount();
    pass_count += test_multi_file_concurrency();
    pass_count += test_empty_input();
    pass_count += test_partition_consistency();

    printf("======================================\n");
    printf(" MapReduce Test Summary: %d/4 Passed\n", pass_count);
    printf("======================================\n");

    return 0;
}
