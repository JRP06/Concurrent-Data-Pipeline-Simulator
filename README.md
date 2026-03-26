# Concurrent Data Pipeline Simulator

A multithreaded producer-consumer pipeline implemented in C using POSIX threads.

## Overview

4 loader threads concurrently load data into a shared buffer while 5 executor 
threads process partitioned segments as data becomes available. Thread 
coordination is handled via mutex locks and condition variables to prevent 
race conditions.

## Concepts Demonstrated

- Multithreading with pthreads
- Mutex locks and condition variables
- Producer-consumer pattern
- Thread-safe shared memory access
- Concurrent data ingestion and parallel processing

## How to Compile and Run

gcc -o memory_sim memory_sim.c -lpthread

./memory_sim