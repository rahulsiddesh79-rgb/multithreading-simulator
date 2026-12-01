"""
Flask Application for the Multithreading Concept Visualizer.
Streams real-time thread lifecycle and queue events using Server-Sent Events (SSE).
"""

import os
import sys
import math
import json
import queue
import socket
import threading
from flask import Flask, render_template, request, Response, jsonify
from engine import MultithreadingSystem

app = Flask(__name__, template_folder="templates", static_folder="static")

PRESETS = {
    "default": {
        "name": "Default Configuration",
        "description": "Balanced baseline from original console program.",
        "num_sources": 3,
        "items_per_source": 5,
        "worker_count": 2,
        "queue_size": 5,
        "source_intervals": [0.05, 0.08, 0.10],
        "processing_delay": 0.10,
        "target_throughput": 10.0,
        "target_avg_latency_ms": 500.0
    },
    "backpressure": {
        "name": "Producer Backpressure & Queue Full",
        "description": "Fast producers and slow workers quickly fill the queue, causing producer threads to block.",
        "num_sources": 5,
        "items_per_source": 6,
        "worker_count": 1,
        "queue_size": 3,
        "source_intervals": [0.02, 0.03, 0.02, 0.04, 0.02],
        "processing_delay": 0.25,
        "target_throughput": 4.0,
        "target_avg_latency_ms": 1000.0
    },
    "starvation": {
        "name": "Worker Starvation (Low Load)",
        "description": "Slow producers and many workers keep the queue mostly empty, leaving workers idle.",
        "num_sources": 2,
        "items_per_source": 4,
        "worker_count": 6,
        "queue_size": 10,
        "source_intervals": [0.30, 0.40],
        "processing_delay": 0.05,
        "target_throughput": 5.0,
        "target_avg_latency_ms": 200.0
    },
    "high_concurrency": {
        "name": "High Concurrency & Throughput",
        "description": "Multiple active sources and workers with balanced queue sizing to maximize parallel throughput.",
        "num_sources": 6,
        "items_per_source": 8,
        "worker_count": 6,
        "queue_size": 8,
        "source_intervals": [0.06, 0.06, 0.07, 0.07, 0.08, 0.08],
        "processing_delay": 0.08,
        "target_throughput": 25.0,
        "target_avg_latency_ms": 300.0
    }
}


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/presets", methods=["GET"])
def get_presets():
    return jsonify(PRESETS)


def _parse_token(token: str):
    """Parse a string token into int, float, or leave as str if non-numeric."""
    try:
        return int(token)
    except ValueError:
        try:
            val = float(token)
            return val if math.isfinite(val) else token
        except ValueError:
            return token


def _parse_custom_values(raw):
    """Parse comma-separated string or list into a list of typed values."""
    if isinstance(raw, list):
        tokens = [str(x).strip() for x in raw if str(x).strip()]
    elif isinstance(raw, str) and raw.strip():
        tokens = [x.strip() for x in raw.split(",") if x.strip()]
    else:
        return None
    return [_parse_token(t) for t in tokens] if tokens else None


@app.route("/api/run", methods=["POST", "GET"])
def run_simulation():
    """
    Executes the Python Multithreading System and streams events via SSE.
    """
    if request.method == "POST":
        config = request.get_json(force=True, silent=True) or {}
    else:
        config = request.args.to_dict()

    try:
        num_sources = int(config.get("num_sources", 3))
        items_per_source = int(config.get("items_per_source", 5))
        worker_count = int(config.get("worker_count", 2))
        queue_size = int(config.get("queue_size", 5))
        processing_delay = float(config.get("processing_delay", 0.10))
        target_throughput = float(config.get("target_throughput", 10.0))
        target_avg_latency_ms = float(config.get("target_avg_latency_ms", 500.0))

        intervals_raw = config.get("source_intervals")
        if isinstance(intervals_raw, list):
            source_intervals = [float(x) for x in intervals_raw]
        elif isinstance(intervals_raw, str) and intervals_raw.strip():
            source_intervals = [float(x.strip()) for x in intervals_raw.split(",") if x.strip()]
        else:
            source_intervals = None

        custom_values = _parse_custom_values(config.get("custom_values"))
    except (ValueError, TypeError) as err:
        return jsonify({"error": f"Invalid parameter: {err}"}), 400

    event_channel = queue.Queue()
    stop_event = threading.Event()

    def event_listener(event_payload):
        if not stop_event.is_set():
            event_channel.put(event_payload)

    system = MultithreadingSystem(
        num_sources=num_sources,
        items_per_source=items_per_source,
        worker_count=worker_count,
        queue_size=queue_size,
        source_intervals=source_intervals,
        processing_delay=processing_delay,
        target_throughput=target_throughput,
        target_avg_latency_ms=target_avg_latency_ms,
        custom_values=custom_values,
        event_callback=event_listener
    )

    def runner_thread():
        try:
            system.run()
        except Exception as exc:
            event_channel.put({"type": "system_error", "data": {"error": str(exc)}})
        finally:
            event_channel.put({"type": "stream_end"})

    t = threading.Thread(target=runner_thread, daemon=True)
    t.start()

    def generate_events():
        while True:
            try:
                event = event_channel.get(timeout=10.0)
                if event.get("type") == "stream_end":
                    yield f"event: done\ndata: {json.dumps({'status': 'complete'})}\n\n"
                    break
                data_json = json.dumps(event)
                yield f"data: {data_json}\n\n"
            except queue.Empty:
                # Keep-alive heartbeat
                yield f": heartbeat\n\n"

    return Response(
        generate_events(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
            "Access-Control-Allow-Origin": "*"
        }
    )


@app.route("/api/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "app": "multithreading-visualizer"})


import sys
import socket

def find_available_port(starting_port=8080, max_attempts=20):
    for port in range(starting_port, starting_port + max_attempts):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(("127.0.0.1", port)) != 0:
                return port
    return starting_port


if __name__ == "__main__":
    # Check if custom port provided via CLI arg or environment variable
    custom_port = None
    if len(sys.argv) > 1 and sys.argv[1].isdigit():
        custom_port = int(sys.argv[1])
    elif os.environ.get("PORT") and os.environ.get("PORT").isdigit():
        custom_port = int(os.environ.get("PORT"))

    port = custom_port if custom_port else find_available_port(8080)

    print("\n" + "=" * 65)
    print("  THREADSYNC — MULTITHREADING VISUALIZER SERVER")
    print("=" * 65)
    print(f"  > Local URL:     http://localhost:{port}")
    print(f"  > Alternative:   http://127.0.0.1:{port}")
    print("=" * 65)
    print("  Press Ctrl+C to stop the server.\n")

    # Bind to 0.0.0.0 so both localhost and 127.0.0.1 connect properly
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
