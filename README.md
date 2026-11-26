# THREADSYNC — Multi-Threaded Concurrency Visualizer

An interactive, high-performance web dashboard and live simulation visualizer for Python's Producer-Consumer multithreading architecture.

---

## 🌟 Key Features

1. **Live Concurrency Pipeline Visualization**:
   - **Source Threads (Producers)**: Real-time thread state cards displaying sleep/generation cadences, progress meters, and dynamic backpressure warnings.
   - **Bounded Buffer (`queue.Queue`)**: Visual FIFO conveyor belt showing queue capacity, real-time item tags (`[S1:#2 | val:12]`), occupancy gauge, and backpressure alerts when full.
   - **Worker Threads (Consumers)**: Active consumer cards showing task dequeue, simulated computation & I/O delays, thread completion counters, and poison-pill termination.
   - **Mutex Synchronization (`results_lock`)**: Visual lock indicator illustrating how race conditions on shared memory are eliminated with mutual exclusion.

2. **Real-time SLA Performance Dashboard**:
   - **Throughput Meter**: Measures items processed per second against your configured SLA target with instant PASS/FAIL status.
   - **End-to-End Latency**: Tracks total creation-to-completion time with SLA comparison.
   - **Mathematical Data Integrity Checker**: Real-time verification that every item was correctly computed ($x^2$), that sequence continuity was maintained, and that 0 errors occurred.
   - **Buffer Utilization & Peak Load**: Demonstrates queue load under varying producer/consumer speed ratios.

3. **Pre-Engineered Scenarios**:
   - ⚡ **Default Balanced**: Baseline parameters from original code (3 sources, 2 workers, queue size 5).
   - 🛑 **Producer Backpressure**: Fast sources with slow workers fill the bounded buffer, forcing producers to block until workers consume.
   - ⏳ **Worker Starvation**: Slow generation intervals leave workers idling/waiting for new items in the queue.
   - 💥 **High Concurrency**: Multiple parallel sources and workers stressing the bounded buffer with high throughput.

4. **Dual Execution Engine**:
   - **Python Backend Mode**: Streams live thread events from actual Python `threading.Thread`, `queue.Queue`, and `threading.Lock` primitives over Server-Sent Events (SSE).
   - **Browser Engine Mode**: 100% self-contained client-side simulation engine so the dashboard runs offline or in standalone HTML mode without any prerequisites!

---

## 🚀 How to Run

### Method 1: Python Flask Server (Live Python Threads via SSE)

1. Open PowerShell or Command Prompt in this folder:
   ```powershell
   cd C:\Users\Varun\.gemini\antigravity\scratch\multithreading-simulator
   ```

2. (Optional) Install dependencies:
   ```powershell
   pip install -r requirements.txt
   ```

3. Launch the application:
   ```powershell
   python app.py
   ```
   *(Or double-click `run.bat` on Windows)*

4. Open your browser and navigate to:
   ```
   http://127.0.0.1:5000
   ```

### Method 2: Standalone Browser Mode (No Server Needed)

You can directly open `index.html` in Google Chrome, Microsoft Edge, or any modern web browser:
```
C:\Users\Varun\.gemini\antigravity\scratch\multithreading-simulator\index.html
```

---

## 🧠 Multithreading Concepts Mapped to Code

| Concept | Python Implementation | Frontend Representation |
| :--- | :--- | :--- |
| **Producer-Consumer Pattern** | `threading.Thread(target=producer)` & `threading.Thread(target=worker)` | Left/Right parallel columns with live thread state tracking |
| **Bounded FIFO Buffer** | `data_queue = queue.Queue(maxsize=queue_size)` | Center animated conveyor belt displaying active queued item tokens |
| **Producer Backpressure** | `data_queue.put(item)` blocks when `data_queue.full()` | Red alert status `BLOCKED (QUEUE FULL)` on source cards |
| **Mutual Exclusion (Mutex)** | `with results_lock:` | Center lock icon switching between `UNLOCKED` and `LOCKED by Worker-X` |
| **Graceful Shutdown (Poison Pill)** | `stop_signal = object(); data_queue.put(stop_signal)` | Worker transition to `TERMINATED (Poison pill received)` |
| **SLA & Integrity Verification** | Math validation `output == input ** 2`, SLA comparisons | Metric cards with instant PASS / FAIL badges |

---

## 📁 Project Structure

```
multithreading-simulator/
├── app.py                  # Flask web server & SSE event streaming endpoints
├── engine.py               # Multithreading engine with thread instrumentation
├── index.html              # Standalone zero-dependency HTML dashboard
├── requirements.txt        # Python dependencies (flask)
├── run.bat                 # Windows one-click startup script
├── templates/
│   └── index.html          # Clean HTML5 structure
└── static/
    ├── css/
    │   └── style.css       # Animations, themes & layout styles
    └── js/
        └── app.js          # Client-side state machine, SSE consumer & UI engine
```
