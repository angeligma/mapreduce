
#include "mr.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hash.h"
#include "kvlist.h"

typedef struct {
  mapper_t mapper;
  kvlist_t *input;
  kvlist_t *output;
} mapper_arg_t;

static void *mapper_thread(void *arg) {
  mapper_arg_t *a = (mapper_arg_t *)arg;
  kvlist_iterator_t *itor = kvlist_iterator_new(a->input);
  for (;;) {
    kvpair_t *pair = kvlist_iterator_next(itor);
    if (pair == NULL) break;
    a->mapper(pair, a->output);
  }
  kvlist_iterator_free(&itor);
  return NULL;
}

typedef struct {
  reducer_t reducer;
  kvlist_t *input;
  kvlist_t *output;
} reducer_arg_t;

static void *reducer_thread(void *arg) {
  reducer_arg_t *a = (reducer_arg_t *)arg;
  kvlist_sort(a->input);

  kvlist_iterator_t *itor = kvlist_iterator_new(a->input);
  kvpair_t *pair = kvlist_iterator_next(itor);

  while (pair != NULL) {
    char *cur_key = pair->key;
    kvlist_t *group = kvlist_new();

    while (pair != NULL && strcmp(pair->key, cur_key) == 0) {
      kvlist_append(group, kvpair_new(pair->key, pair->value));
      pair = kvlist_iterator_next(itor);
    }

    a->reducer(cur_key, group, a->output);
    kvlist_free(&group);
  }

  kvlist_iterator_free(&itor);
  return NULL;
}

void map_reduce(mapper_t mapper, size_t num_mapper, reducer_t reducer,
                size_t num_reducer, kvlist_t *input, kvlist_t *output) {
  kvlist_t **map_inputs = malloc(num_mapper * sizeof(kvlist_t *));
  for (size_t i = 0; i < num_mapper; i++) map_inputs[i] = kvlist_new();

  {
    size_t idx = 0;
    kvlist_iterator_t *itor = kvlist_iterator_new(input);
    for (;;) {
      kvpair_t *pair = kvlist_iterator_next(itor);
      if (pair == NULL) break;
      kvlist_append(map_inputs[idx % num_mapper],
                    kvpair_new(pair->key, pair->value));
      idx++;
    }
    kvlist_iterator_free(&itor);
  }

  kvlist_t **map_outputs = malloc(num_mapper * sizeof(kvlist_t *));
  mapper_arg_t *margs = malloc(num_mapper * sizeof(mapper_arg_t));
  pthread_t *mthreads = malloc(num_mapper * sizeof(pthread_t));

  for (size_t i = 0; i < num_mapper; i++) {
    map_outputs[i] = kvlist_new();
    margs[i].mapper = mapper;
    margs[i].input = map_inputs[i];
    margs[i].output = map_outputs[i];
    pthread_create(&mthreads[i], NULL, mapper_thread, &margs[i]);
  }
  for (size_t i = 0; i < num_mapper; i++) pthread_join(mthreads[i], NULL);

  for (size_t i = 0; i < num_mapper; i++) kvlist_free(&map_inputs[i]);
  free(map_inputs);
  free(mthreads);
  free(margs);

  kvlist_t **reduce_inputs = malloc(num_reducer * sizeof(kvlist_t *));
  for (size_t i = 0; i < num_reducer; i++) reduce_inputs[i] = kvlist_new();

  for (size_t i = 0; i < num_mapper; i++) {
    kvlist_iterator_t *itor = kvlist_iterator_new(map_outputs[i]);
    for (;;) {
      kvpair_t *pair = kvlist_iterator_next(itor);
      if (pair == NULL) break;
      size_t bucket = hash(pair->key) % num_reducer;
      kvlist_append(reduce_inputs[bucket], kvpair_new(pair->key, pair->value));
    }
    kvlist_iterator_free(&itor);
    kvlist_free(&map_outputs[i]);
  }
  free(map_outputs);

  kvlist_t **reduce_outputs = malloc(num_reducer * sizeof(kvlist_t *));
  reducer_arg_t *rargs = malloc(num_reducer * sizeof(reducer_arg_t));
  pthread_t *rthreads = malloc(num_reducer * sizeof(pthread_t));

  for (size_t i = 0; i < num_reducer; i++) {
    reduce_outputs[i] = kvlist_new();
    rargs[i].reducer = reducer;
    rargs[i].input = reduce_inputs[i];
    rargs[i].output = reduce_outputs[i];
    pthread_create(&rthreads[i], NULL, reducer_thread, &rargs[i]);
  }
  for (size_t i = 0; i < num_reducer; i++) pthread_join(rthreads[i], NULL);

  for (size_t i = 0; i < num_reducer; i++) kvlist_free(&reduce_inputs[i]);
  free(reduce_inputs);
  free(rthreads);
  free(rargs);

  for (size_t i = 0; i < num_reducer; i++) {
    kvlist_extend(output, reduce_outputs[i]);
    kvlist_free(&reduce_outputs[i]);
  }
  free(reduce_outputs);
}
