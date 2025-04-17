#pragma once
#include "filesystem.hpp"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <condition_variable>
#include <cstdint>
#include <fcntl.h>
#include <functional>
#include <mutex>
#include <pthread.h>
#include <queue>
#include <sched.h>
#include <thread>
#include <unistd.h>
#include <vector>

class SpinLock {
public:
  SpinLock() : flag(ATOMIC_FLAG_INIT) {}

  void lock() {
    // 使用test_and_set进行自旋，直到成功获取锁
    while (flag.test_and_set()) {
      sched_yield();
    }
  }

  void unlock() {
    // 释放锁
    flag.clear();
  }

private:
  std::atomic_flag flag;
};

class TaskQueue {
public:
  std::queue<std::function<void()>> tasks;
  std::atomic<uint32_t> has_task{false}; // 用于自旋等待任务
  SpinLock lock;                         // 替换为自定义的SpinLock
};

class ThreadPool {
public:
  ThreadPool()
      : stop(false), thread_id_allocator(0), next_queue(0), queue_count(0),
        thread_count(0) {}

  ThreadPool(uint32_t tc)
      : stop(false), thread_id_allocator(0), next_queue(0), queue_count(tc / 4),
        thread_count(tc) {
    assert(thread_count <= max_threads && "Thread count exceeds max_threads");
    for (uint32_t i = 0; i < queue_count; ++i) {
      task_queues[i].lock.lock();
      task_queues[i].tasks = std::queue<std::function<void()>>();
      task_queues[i].has_task.store(false);
      task_queues[i].lock.unlock();
    }
    for (uint32_t i = 0; i < thread_count; ++i) {
      pthread_t thread;
      pthread_create(&thread, nullptr, ThreadPool::worker_thread, this);
      workers[i] = thread;
    }
  }

  ~ThreadPool() { destroy(); }

  void destroy() {
    stop = true;
    for (uint32_t i = 0; i < queue_count; ++i) {
      task_queues[i].lock.lock();
      task_queues[i].has_task.store(true); // 确保线程退出自旋等待
      task_queues[i].lock.unlock();
    }
    for (uint32_t i = 0; i < thread_count; ++i) {
      pthread_join(workers[i], nullptr);
    }
    // 清理任务队列
    for (uint32_t i = 0; i < queue_count; ++i) {
      task_queues[i].lock.lock();
      task_queues[i].tasks = std::queue<std::function<void()>>();
      task_queues[i].has_task.store(false);
      task_queues[i].lock.unlock();
    }
    thread_id_allocator = 0;
    thread_count = 0;
    queue_count = 0;
    stop = false;
  }

  void set_thread_count(uint32_t tc) {
    destroy();
    thread_count = tc;
    assert(thread_count <= max_threads && "Thread count exceeds max_threads");
    queue_count = thread_count / 4;
    for (uint32_t i = 0; i < thread_count; ++i) {
      pthread_t thread;
      pthread_create(&thread, nullptr, ThreadPool::worker_thread, this);
      workers[i] = thread;
    }
  }

  void enqueue(std::function<void()> task) {
    uint32_t queue_index = next_queue.fetch_add(1) % queue_count;
    task_queues[queue_index].lock.lock();
    task_queues[queue_index].tasks.push(std::move(task));
    task_queues[queue_index].has_task.store(true);
    task_queues[queue_index].lock.unlock();
  }

  void bind_cpu(uint32_t cpu_id) {
#ifdef OS_CHCORE
    cpu_set_t cpu_set;
    CPU_ZERO(&cpu_set);
    CPU_SET(cpu_id, &cpu_set);
    sched_setaffinity(-2, sizeof(cpu_set), &cpu_set);
    sched_yield();
#else
    cpu_set_t cpu_set;
    CPU_ZERO(&cpu_set);
    CPU_SET(cpu_id, &cpu_set);
    pthread_setaffinity_np(pthread_self(), sizeof(cpu_set), &cpu_set);
    sched_yield();
#endif
  }

private:
  static void *worker_thread(void *arg) {
    auto *pool = static_cast<ThreadPool *>(arg);
    thread_id = pool->thread_id_allocator++;
    pool->bind_cpu(thread_id);
    TaskQueue &queue = pool->task_queues[get_task_queue_index(thread_id)];
    while (true) {
      std::function<void()> task;
      while (true) {
        queue.lock.lock();
        if (!queue.tasks.empty()) {
          task = std::move(queue.tasks.front());
          queue.tasks.pop();
          if (queue.tasks.empty()) {
            queue.has_task.store(false);
          }
          queue.lock.unlock();
          break;
        }
        queue.lock.unlock();
        if (pool->stop)
          return nullptr;
        while (!queue.has_task.load()) {
          if (pool->stop)
            return nullptr;
          sched_yield(); // 自旋等待
        }
      }
      if (task) {
        task();
      }
    }
  }

  static uint32_t get_task_queue_index(uint32_t td) { return td / 4; }

  static constexpr uint32_t max_threads = 128;
  pthread_t workers[max_threads];
  TaskQueue task_queues[max_threads / 4];
  uint32_t queue_count;
  uint32_t thread_count;
  std::atomic<bool> stop;
  std::atomic<uint32_t> thread_id_allocator;
  std::atomic<uint32_t> next_queue;

public:
  static thread_local uint32_t thread_id;
};

class Parallel {
  static uint32_t thread_count;
  static ThreadPool thread_pool;

  static const uint64_t min_chunk_size;

public:
  static void SetThreadCount(uint32_t threads) {
    thread_count = threads;
    thread_pool.set_thread_count(threads);
  }

  template <typename Func> static void Invoke(Func func, uint32_t threads) {
    std::atomic<uint32_t> remaining_tasks(threads);
    std::mutex completion_mutex;
    std::condition_variable completion_condition;

    for (uint32_t i = 0; i < threads; ++i) {
      thread_pool.enqueue([=, &func, &remaining_tasks, &completion_mutex,
                           &completion_condition] {
        func(i);
        if (--remaining_tasks == 0) {
          std::lock_guard<std::mutex> lock(completion_mutex);
          completion_condition.notify_one();
        }
      });
    }

    std::unique_lock<std::mutex> lock(completion_mutex);
    completion_condition.wait(
        lock, [&remaining_tasks] { return remaining_tasks == 0; });
  }

  template <typename Func>
  static void For(Func func, uint64_t start, uint64_t end, uint64_t incr = 1,
                  int64_t user_defined_chunk_size = -1) {
    uint64_t chunk_size;
    // Adjust chunk size to account for 'incr'
    if (user_defined_chunk_size == -1) {
      chunk_size = std::max(
          ((end - start + incr - 1) / incr + thread_count - 1) / thread_count,
          min_chunk_size);
    } else {
      chunk_size = user_defined_chunk_size;
    }

    uint64_t total_chunks =
        ((end - start + incr - 1) / incr + chunk_size - 1) / chunk_size;

    std::atomic<uint32_t> remaining_tasks(total_chunks);
    std::mutex completion_mutex;
    std::condition_variable completion_condition;

    for (uint32_t i = 0; i < total_chunks; ++i) {
      uint64_t per_thread_start = start + i * chunk_size * incr;
      uint64_t per_thread_end =
          std::min(per_thread_start + chunk_size * incr, end);

      thread_pool.enqueue([=, &func, &remaining_tasks, &completion_mutex,
                           &completion_condition] {
        for (uint64_t j = per_thread_start; j < per_thread_end; j += incr) {
          func(j);
        }
        if (--remaining_tasks == 0) {
          std::lock_guard<std::mutex> lock(completion_mutex);
          completion_condition.notify_one();
        }
      });

      if (per_thread_end == end) {
        break;
      }
    }

    std::unique_lock<std::mutex> lock(completion_mutex);
    completion_condition.wait(
        lock, [&remaining_tasks] { return remaining_tasks == 0; });
  }

  template <typename ReduceFunc, typename T>
  static T Reduce(ReduceFunc rfunc, T init, uint64_t start, uint64_t end) {
    uint64_t chunk_size = std::max(
        (end - start + thread_count - 1) / thread_count, min_chunk_size);

    std::vector<T> results(thread_count, init);
    std::atomic<uint32_t> remaining_tasks(thread_count);
    std::mutex completion_mutex;
    std::condition_variable completion_condition;

    for (uint32_t i = 0; i < thread_count; ++i) {
      uint64_t per_thread_start = start + i * chunk_size;
      uint64_t per_thread_end = std::min(per_thread_start + chunk_size, end);

      thread_pool.enqueue([=, &rfunc, &results, &remaining_tasks,
                           &completion_mutex, &completion_condition] {
        for (uint64_t j = per_thread_start; j < per_thread_end; ++j) {
          rfunc(results[i], j);
        }
        if (--remaining_tasks == 0) {
          std::lock_guard<std::mutex> lock(completion_mutex);
          completion_condition.notify_one();
        }
      });

      if (per_thread_end == end) {
        break;
      }
    }

    std::unique_lock<std::mutex> lock(completion_mutex);
    completion_condition.wait(
        lock, [&remaining_tasks] { return remaining_tasks == 0; });

    T result = init;
    for (auto &res : results) {
      result = rfunc(result, res);
    }

    return result;
  }

  template <typename Func, typename ReduceFunc, typename T>
  static T Reduce(Func func, ReduceFunc rfunc, T init, uint32_t threads) {
    std::vector<T> results(threads, init);
    std::atomic<uint32_t> remaining_tasks(threads);
    std::mutex completion_mutex;
    std::condition_variable completion_condition;

    for (uint32_t t_i = 0; t_i < threads; t_i++) {
      thread_pool.enqueue([&func, &results, t_i, &remaining_tasks,
                           &completion_mutex, &completion_condition]() {
        results[t_i] = func(t_i);
        if (--remaining_tasks == 0) {
          std::lock_guard<std::mutex> lock(completion_mutex);
          completion_condition.notify_one();
        }
      });
    }

    std::unique_lock<std::mutex> lock(completion_mutex);
    completion_condition.wait(
        lock, [&remaining_tasks] { return remaining_tasks == 0; });

    T reducer = init;
    for (uint32_t t_i = 0; t_i < threads; t_i++) {
      rfunc(reducer, results[t_i]);
    }
    return reducer;
  }
};
