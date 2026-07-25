## Multi-threaded MapReduce Library in C

A thread-parallel MapReduce library implemented in C with
POSIX threads — splitting, mapping, shuffling, and reducing arbitrary
key-value data across a configurable number of mapper and reducer threads,
demonstrated with a parallel word-count program.

**Stack:** C · POSIX threads (`pthread.h`) · Valgrind · clang-format

### Overview

Implements the core `map_reduce` engine behind Google's MapReduce
programming model: a caller supplies a `mapper` function, a `reducer`
function, and a list of input key-value pairs, and the library handles
splitting the work across threads, grouping intermediate results by key,
and running the reduction in parallel — all without the caller needing to
touch a thread or a lock directly. A parallel word-count tool is built on
top of the library as both a demonstration and a correctness/performance
test harness.

### Highlights

- **Configurable thread-level parallelism** — the number of mapper and
  reducer threads is caller-specified, so the same library scales from a
  single-threaded run (useful for debugging) up to many threads working
  concurrently on independent partitions of the data
- **Correct key grouping across threads (shuffle phase)** — after mapping,
  all intermediate pairs sharing the same key are guaranteed to land
  together before being handed to a reducer, so aggregation functions like
  word counting produce correct totals regardless of how many threads were
  used or the order work happened to complete in
- **Thread-safe use of an otherwise non-thread-safe list structure** — the
  underlying key-value list type isn't safe for concurrent modification by
  design, so the library layers its own synchronization on top to safely
  merge results being produced by many mapper/reducer threads at once
  without corrupting shared state
- **Leak-free, segfault-free under concurrency** — memory allocated for
  intermediate and output key-value pairs is fully tracked and released
  even when many threads are allocating and freeing concurrently, verified
  clean under Valgrind
- **General-purpose library, not a one-off program** — exposes a small,
  reusable C API (`map_reduce`, plus mapper/reducer function pointer types)
  that any program can link against and drive with its own map/reduce
  logic, rather than being hardwired to a single use case

### How it works

The input key-value list is first split into as many smaller sublists as
there are mapper threads, so each thread can work on an independent slice
of the input with no shared state between them. Each mapper thread then
runs the caller-provided map function over its slice, producing a stream of
intermediate key-value pairs — for word count, this is where each word in
each input becomes its own `(word, 1)` pair.

Those intermediate results then go through a shuffle phase, which
redistributes all the pairs across a fixed number of buckets — one per
reducer thread — with the critical guarantee that every pair sharing the
same key ends up in the same bucket. This is what makes the reduce phase
correct: a reducer thread only ever sees a bucket where it can safely
assume every entry it's handed shares one key.

Reducer threads then run in parallel over their assigned buckets, grouping
entries by key within the bucket, calling the caller's reduce function on
each group, and appending the collapsed result to their own output list.
For word count, this is the step that sums all the `1`s associated with a
given word into a final count. Once every reducer thread finishes, their
individual output lists are concatenated into the single result list
returned to the caller.

Because multiple threads are producing intermediate and output pairs
concurrently, all access to shared list structures is coordinated with
explicit synchronization, and every piece of dynamically allocated memory
— key-value pairs, iterators, intermediate lists — is freed as soon as it's
no longer needed, keeping the whole pipeline leak-free under Valgrind even
as thread counts scale up.
