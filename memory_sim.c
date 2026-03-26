
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>     // usleep
#include <time.h>       // time

#define N 20
#define NUM_LOADERS 4
#define NUM_EXECUTORS 5

// status values
#define NOT_LOADED 0
#define LOADING    1
#define LOADED     2

// global arrays
int data_buf[N];
int status[N];

// synchronization
pthread_mutex_t mtx = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t  cv  = PTHREAD_COND_INITIALIZER;

// count of how many elements have been loaded
int loaded_count = 0;

// executor partial sums
long partial_sums[NUM_EXECUTORS];

// Helper: pick a not-loaded index; returns -1 if none available
int pick_not_loaded_index() {
    // caller must hold mtx
    int start = rand() % N;
    for (int i = 0; i < N; ++i) {
        int idx = (start + i) % N;
        if (status[idx] == NOT_LOADED) return idx;
    }
    return -1;
}

void *loader_thread(void *arg) {
    long id = (long) arg;

    // seed randomness differently for each loader thread
    unsigned int seed = (unsigned int)(time(NULL) ^ (id << 16));
    while (1) {
        int idx = -1;

        pthread_mutex_lock(&mtx);
        if (loaded_count >= N) {
            pthread_mutex_unlock(&mtx);
            break; // done
        }

        idx = pick_not_loaded_index();
        if (idx != -1) {
            // claim this index for loading
            status[idx] = LOADING;
            pthread_mutex_unlock(&mtx);

            // simulate loading time (random small delay)
            // use usleep for subsecond delays: between 100ms and 500ms
            int delay_us = 100000 + (rand_r(&seed) % 400000);
            usleep(delay_us);

            // generate random integer to store
            int value = rand_r(&seed) % 1000; // example range 0..999

            pthread_mutex_lock(&mtx);
            data_buf[idx] = value;
            status[idx] = LOADED;
            loaded_count++;
            printf("[Loader %ld] loaded index %d with value %d (total loaded: %d)\n",
                   id, idx, value, loaded_count);
            // wake up executors potentially waiting for this element
            pthread_cond_broadcast(&cv);
            pthread_mutex_unlock(&mtx);
        } else {
            // no available not-loaded element found, maybe others loading
            // if loaded_count >= N we will exit next iteration; otherwise wait briefly to avoid busy loop
            pthread_mutex_unlock(&mtx);
            usleep(50000); // 50ms short sleep
        }
    }

    printf("[Loader %ld] finishing.\n", id);
    return NULL;
}

typedef struct {
    int exe_id;
    int start_idx;
    int end_idx; // inclusive
} exe_arg_t;

void *executor_thread(void *arg) {
    exe_arg_t *e = (exe_arg_t *) arg;
    int id = e->exe_id;
    int s = e->start_idx;
    int t = e->end_idx;
    long sum = 0;

    for (int i = s; i <= t; ++i) {
        pthread_mutex_lock(&mtx);
        // wait until this element is LOADED
        while (status[i] != LOADED) {
            // If everything is loaded but this element isn't -> shouldn't happen (logic), but we wait anyway
            pthread_cond_wait(&cv, &mtx);
        }
        // Now it's loaded; copy value
        int v = data_buf[i];
        pthread_mutex_unlock(&mtx);

        sum += v;
    }

    partial_sums[id] = sum;
    printf("[Executor %d] computed partial sum for indices %d..%d = %ld\n", id, s, t, sum);
    return NULL;
}

int main(void) {
    // initialize arrays
    for (int i = 0; i < N; ++i) {
        data_buf[i] = -1;
        status[i] = NOT_LOADED;
    }
    for (int i = 0; i < NUM_EXECUTORS; ++i) partial_sums[i] = 0;

    pthread_t loaders[NUM_LOADERS];
    pthread_t executors[NUM_EXECUTORS];
    exe_arg_t exe_args[NUM_EXECUTORS];

    // create executor threads first (they will wait on condition variable until elements are loaded)
    for (int i = 0; i < NUM_EXECUTORS; ++i) {
        exe_args[i].exe_id = i;
        exe_args[i].start_idx = i * 4;
        exe_args[i].end_idx   = i * 4 + 3;
        if (pthread_create(&executors[i], NULL, executor_thread, &exe_args[i]) != 0) {
            perror("pthread_create executor");
            exit(EXIT_FAILURE);
        }
    }

    // create loader threads
    for (long i = 0; i < NUM_LOADERS; ++i) {
        if (pthread_create(&loaders[i], NULL, loader_thread, (void *)i) != 0) {
            perror("pthread_create loader");
            exit(EXIT_FAILURE);
        }
    }

    // wait for loader threads to finish
    for (int i = 0; i < NUM_LOADERS; ++i) {
        if (pthread_join(loaders[i], NULL) != 0) {
            perror("pthread_join loader");
        }
    }

    // By now all elements should be loaded. We still need to join the executors.
    // It's possible executors have finished already; join them.
    for (int i = 0; i < NUM_EXECUTORS; ++i) {
        if (pthread_join(executors[i], NULL) != 0) {
            perror("pthread_join executor");
        }
    }

    // print partial sums and total
    long total = 0;
    printf("\nPartial sums from executors:\n");
    for (int i = 0; i < NUM_EXECUTORS; ++i) {
        printf("  Executor %d (indices %d..%d): %ld\n", i, i*4, i*4+3, partial_sums[i]);
        total += partial_sums[i];
    }

    printf("Total sum = %ld\n", total);

    // cleanup
    pthread_mutex_destroy(&mtx);
    pthread_cond_destroy(&cv);

    return 0;
}