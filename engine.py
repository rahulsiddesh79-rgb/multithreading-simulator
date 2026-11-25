"""
Multithreading Data Processing Engine with Real-Time Instrumentation.
Preserves the user's exact producer-consumer multithreading architecture
while emitting fine-grained thread lifecycle and synchronization events.
"""

import threading
import queue
import time
import math
from typing import Dict, Any, Callable, Optional, List


class MultithreadingSystem:
    def __init__(
        self,
        num_sources: int = 3,
        items_per_source: int = 5,
        worker_count: int = 2,
        queue_size: int = 5,
        source_intervals: Optional[List[float]] = None,
        processing_delay: float = 0.10,
        target_throughput: float = 10.0,
        target_avg_latency_ms: float = 500.0,
        event_callback: Optional[Callable[[Dict[str, Any]], None]] = None
    ):
        self.num_sources = max(1, num_sources)
        self.items_per_source = max(1, items_per_source)
        self.worker_count = max(1, worker_count)
        self.queue_size = max(1, queue_size)
        
        default_intervals = [0.05, 0.08, 0.10]
        if source_intervals and len(source_intervals) >= self.num_sources:
            self.source_intervals = source_intervals[:self.num_sources]
        else:
            self.source_intervals = [
                default_intervals[i] if i < len(default_intervals) else 0.10
                for i in range(self.num_sources)
            ]
            
        self.processing_delay = max(0.0, processing_delay)
        self.target_throughput = max(0.01, target_throughput)
        self.target_avg_latency_ms = max(0.01, target_avg_latency_ms)
        self.event_callback = event_callback or (lambda evt: None)

        # Core thread-safety primitives exactly as in user code
        self.data_queue = queue.Queue(maxsize=self.queue_size)
        self.results_lock = threading.Lock()
        
        self.results = []
        self.errors = []
        self.stop_signal = object()
        
        self._is_running = False
        self._start_time = 0.0

    def _emit(self, event_type: str, data: Optional[Dict[str, Any]] = None):
        """Thread-safe dispatch of instrumentation events for the frontend."""
        payload = {
            "type": event_type,
            "timestamp": time.perf_counter() - self._start_time if self._is_running else 0.0,
            "data": data or {}
        }
        try:
            self.event_callback(payload)
        except Exception:
            pass

    def run(self) -> Dict[str, Any]:
        self._is_running = True
        self._start_time = time.perf_counter()
        self.results.clear()
        self.errors.clear()

        self._emit("system_start", {
            "num_sources": self.num_sources,
            "items_per_source": self.items_per_source,
            "total_expected": self.num_sources * self.items_per_source,
            "worker_count": self.worker_count,
            "queue_size": self.queue_size,
            "source_intervals": self.source_intervals,
            "processing_delay": self.processing_delay,
            "target_throughput": self.target_throughput,
            "target_avg_latency_ms": self.target_avg_latency_ms
        })

        def producer(source_id: int):
            self._emit("producer_start", {"source_id": source_id})
            interval = self.source_intervals[source_id - 1]

            for sequence in range(1, self.items_per_source + 1):
                # Simulate generation cadence
                self._emit("producer_waiting", {
                    "source_id": source_id,
                    "sequence": sequence,
                    "interval": interval
                })
                time.sleep(interval)

                item = {
                    "source": source_id,
                    "sequence": sequence,
                    "value": source_id * 10 + sequence,
                    "created_at": time.perf_counter()
                }

                # Check if queue is full before put to visualize backpressure
                is_full = self.data_queue.full()
                if is_full:
                    self._emit("queue_full_blocked", {
                        "source_id": source_id,
                        "item": item,
                        "current_qsize": self.data_queue.qsize(),
                        "maxsize": self.queue_size
                    })

                self.data_queue.put(item)

                self._emit("item_enqueued", {
                    "source_id": source_id,
                    "item": {
                        "source": item["source"],
                        "sequence": item["sequence"],
                        "value": item["value"],
                        "created_at": item["created_at"]
                    },
                    "current_qsize": self.data_queue.qsize(),
                    "maxsize": self.queue_size
                })

            self._emit("producer_done", {"source_id": source_id})

        def worker(worker_id: int):
            worker_name = f"Worker-{worker_id}"
            self._emit("worker_start", {"worker_id": worker_id, "worker_name": worker_name})

            while True:
                self._emit("worker_waiting", {
                    "worker_id": worker_id,
                    "worker_name": worker_name,
                    "current_qsize": self.data_queue.qsize()
                })

                item = self.data_queue.get()

                try:
                    if item is self.stop_signal:
                        self._emit("worker_stop_signal", {
                            "worker_id": worker_id,
                            "worker_name": worker_name
                        })
                        return

                    processing_start = time.perf_counter()
                    value = item["value"]

                    self._emit("worker_processing_start", {
                        "worker_id": worker_id,
                        "worker_name": worker_name,
                        "item": item,
                        "input": value,
                        "delay": self.processing_delay,
                        "current_qsize": self.data_queue.qsize()
                    })

                    if not isinstance(value, (int, float)):
                        raise ValueError("Input must be numeric")

                    output = value ** 2

                    # Simulate waiting for external I/O
                    time.sleep(self.processing_delay)

                    finished = time.perf_counter()

                    row = {
                        "source": item["source"],
                        "sequence": item["sequence"],
                        "input": value,
                        "output": output,
                        "worker": worker_name,
                        "processing_ms": 1000 * (finished - processing_start),
                        "latency_ms": 1000 * (finished - item["created_at"])
                    }

                    # Mutex lock acquisition to protect shared results
                    self._emit("lock_acquire_requested", {
                        "worker_id": worker_id,
                        "worker_name": worker_name
                    })

                    with self.results_lock:
                        self._emit("lock_acquired", {
                            "worker_id": worker_id,
                            "worker_name": worker_name
                        })
                        self.results.append(row)

                    self._emit("lock_released", {
                        "worker_id": worker_id,
                        "worker_name": worker_name
                    })

                    self._emit("worker_item_finished", {
                        "worker_id": worker_id,
                        "worker_name": worker_name,
                        "row": row,
                        "total_results": len(self.results)
                    })

                except Exception as exc:
                    err_msg = f"Source {item.get('source', '?')}, item {item.get('sequence', '?')}: {exc}"
                    with self.results_lock:
                        self.errors.append(err_msg)
                    self._emit("worker_error", {
                        "worker_id": worker_id,
                        "worker_name": worker_name,
                        "error": err_msg
                    })

                finally:
                    self.data_queue.task_done()

        workers = [
            threading.Thread(
                target=worker,
                args=(i + 1,),
                name=f"Worker-{i + 1}"
            )
            for i in range(self.worker_count)
        ]

        producers = [
            threading.Thread(
                target=producer,
                args=(source_id,),
                name=f"Source-{source_id}"
            )
            for source_id in range(1, self.num_sources + 1)
        ]

        start = time.perf_counter()

        for thread in workers + producers:
            thread.start()

        # Wait for all sources to finish generating items
        for thread in producers:
            thread.join()

        self._emit("all_producers_joined", {
            "queue_size_remaining": self.data_queue.qsize()
        })

        # Wait for all generated items to be processed
        self.data_queue.join()

        elapsed = time.perf_counter() - start

        # Send one stop signal to each worker (Poison Pill Pattern)
        self._emit("sending_stop_signals", {"worker_count": len(workers)})
        for _ in workers:
            self.data_queue.put(self.stop_signal)

        self.data_queue.join()

        for thread in workers:
            thread.join()

        self._emit("all_workers_joined", {})

        count = len(self.results)

        expected = {
            (source_id, sequence)
            for source_id in range(1, self.num_sources + 1)
            for sequence in range(1, self.items_per_source + 1)
        }

        actual = {
            (row["source"], row["sequence"])
            for row in self.results
        }

        correct = all(
            row["input"] == (row["source"] * 10 + row["sequence"])
            and row["output"] == row["input"] ** 2
            for row in self.results
        )

        integrity = (
            count == len(expected)
            and actual == expected
            and correct
            and not self.errors
        )

        avg_processing = (
            sum(row["processing_ms"] for row in self.results) / count
            if count else 0.0
        )
        avg_latency = (
            sum(row["latency_ms"] for row in self.results) / count
            if count else 0.0
        )
        throughput = count / elapsed if elapsed > 0 else 0.0

        metrics = {
            "workers": self.worker_count,
            "sources": self.num_sources,
            "items_per_source": self.items_per_source,
            "expected_count": len(expected),
            "processed": count,
            "errors_count": len(self.errors),
            "seconds": elapsed,
            "throughput": throughput,
            "target_throughput": self.target_throughput,
            "throughput_pass": throughput >= self.target_throughput,
            "processing_ms": avg_processing,
            "latency_ms": avg_latency,
            "target_avg_latency_ms": self.target_avg_latency_ms,
            "latency_pass": avg_latency <= self.target_avg_latency_ms,
            "integrity": integrity,
            "errors": self.errors
        }

        self._emit("system_finished", {
            "metrics": metrics,
            "results_count": len(self.results)
        })

        self._is_running = False
        return {
            "metrics": metrics,
            "results": self.results,
            "errors": self.errors
        }
