/**
 * ============================================================================
 * THREADSYNC — Multi-Threaded Concurrency Visualizer
 * Client-Side Application Logic, SSE Stream Consumer & Visual Engine
 * ============================================================================
 */

// ----------------------------------------------------------------------------
// 1. SYSTEM STATE & GLOBAL VARIABLES
// ----------------------------------------------------------------------------
let engineMode = 'browser'; // 'backend' (Flask SSE) or 'browser' (Client-side simulation)
let inputMode = 'auto';   // 'auto' (source * 10 + seq) or 'custom' (user-entered values)
let isRunning = false;
let sseEventSource = null;
let browserSimTimer = null;

let simStartTime = 0;
let expectedTotalItems = 15;
let processedResults = [];
let simulationErrors = [];
let currentQueue = [];
let activeLockHolder = null;
let producerStates = {};
let workerStates = {};

// ----------------------------------------------------------------------------
// 2. PRESET SCENARIO CONFIGURATIONS
// ----------------------------------------------------------------------------
const PRESET_CONFIGS = {
  default: {
    sources: 3,
    items: 5,
    workers: 2,
    queue: 5,
    intervals: "0.05, 0.08, 0.10",
    delay: 0.10,
    targetTp: 10.0,
    targetLat: 500.0
  },
  backpressure: {
    sources: 5,
    items: 6,
    workers: 1,
    queue: 3,
    intervals: "0.02, 0.03, 0.02, 0.04, 0.02",
    delay: 0.25,
    targetTp: 4.0,
    targetLat: 1000.0
  },
  starvation: {
    sources: 2,
    items: 4,
    workers: 6,
    queue: 10,
    intervals: "0.30, 0.40",
    delay: 0.05,
    targetTp: 5.0,
    targetLat: 200.0
  },
  high_concurrency: {
    sources: 6,
    items: 8,
    workers: 6,
    queue: 8,
    intervals: "0.06, 0.06, 0.07, 0.07, 0.08, 0.08",
    delay: 0.08,
    targetTp: 25.0,
    targetLat: 300.0
  }
};

// ----------------------------------------------------------------------------
// 3. INITIALIZATION & BACKEND DISCOVERY
// ----------------------------------------------------------------------------
function init() {
  checkBackendAvailability();
  updateConfigReadouts();
  renderVisualPipeline();
}

async function checkBackendAvailability() {
  try {
    const res = await fetch('/api/health');
    if (res.ok) {
      const dot = document.getElementById('backend-dot');
      if (dot) dot.className = "w-2 h-2 rounded-full bg-emerald-400";
    }
  } catch (e) {
    const dot = document.getElementById('backend-dot');
    if (dot) dot.className = "w-2 h-2 rounded-full bg-slate-500";
  }
}

// ----------------------------------------------------------------------------
// 4. ENGINE MODE SWITCHING
// ----------------------------------------------------------------------------
function setEngineMode(mode) {
  engineMode = mode;
  const bBtn = document.getElementById('mode-backend-btn');
  const wBtn = document.getElementById('mode-browser-btn');
  if (mode === 'backend') {
    if (bBtn) bBtn.className = "px-2.5 py-1 rounded font-medium bg-indigo-600 text-white shadow-sm flex items-center gap-1.5";
    if (wBtn) wBtn.className = "px-2.5 py-1 rounded font-medium text-slate-400 hover:text-white flex items-center gap-1.5";
    logTimeline("Switched execution mode to Python Backend (SSE streaming from live Python threads).", "sys");
  } else {
    if (wBtn) wBtn.className = "px-2.5 py-1 rounded font-medium bg-indigo-600 text-white shadow-sm flex items-center gap-1.5";
    if (bBtn) bBtn.className = "px-2.5 py-1 rounded font-medium text-slate-400 hover:text-white flex items-center gap-1.5";
    logTimeline("Switched execution mode to Browser Engine (Client-side simulation).", "sys");
  }
}

// ----------------------------------------------------------------------------
// 5. PRESETS, CUSTOM INPUT & CONFIG READOUTS
// ----------------------------------------------------------------------------
function setInputMode(mode) {
  inputMode = mode;
  const autoBtn = document.getElementById('input-mode-auto-btn');
  const customBtn = document.getElementById('input-mode-custom-btn');
  const customBox = document.getElementById('custom-input-container');
  const countBadge = document.getElementById('custom-input-count-badge');
  const itemsSlider = document.getElementById('input-items');

  if (mode === 'custom') {
    if (customBtn) customBtn.className = "px-2.5 py-1 rounded font-medium transition-all bg-cyan-600 text-white shadow-sm";
    if (autoBtn) autoBtn.className = "px-2.5 py-1 rounded font-medium transition-all text-slate-400 hover:text-white";
    if (customBox) customBox.classList.remove('hidden');
    if (countBadge) countBadge.classList.remove('hidden');
    if (itemsSlider) itemsSlider.disabled = true;
    logTimeline("Switched to Custom Input Values mode.", "sys");
  } else {
    if (autoBtn) autoBtn.className = "px-2.5 py-1 rounded font-medium transition-all bg-indigo-600 text-white shadow-sm";
    if (customBtn) customBtn.className = "px-2.5 py-1 rounded font-medium transition-all text-slate-400 hover:text-white";
    if (customBox) customBox.classList.add('hidden');
    if (countBadge) countBadge.classList.add('hidden');
    if (itemsSlider) itemsSlider.disabled = false;
    logTimeline("Switched to Auto-Generated input mode.", "sys");
  }
  updateConfigReadouts();
}

function fillSampleCustomInput(kind) {
  const input = document.getElementById('input-custom-values');
  if (!input) return;
  if (kind === 'error') {
    input.value = "5, 12, abc, 8, 25, xyz, 14";
  } else {
    input.value = "4, 9, 12, 15, 22, 30, 7, 18, 25";
  }
  if (inputMode !== 'custom') setInputMode('custom');
  else updateConfigReadouts();
}

function parseCustomValues() {
  const el = document.getElementById('input-custom-values');
  if (!el) return [];
  const rawTokens = el.value.split(/[\s,]+/).map(t => t.trim()).filter(t => t.length > 0);
  return rawTokens.map(tok => {
    const num = Number(tok);
    return (tok !== '' && Number.isFinite(num)) ? num : tok;
  });
}

function getSourceTotals(numSources, itemsPerSource) {
  const totals = {};
  if (inputMode === 'custom') {
    const vals = parseCustomValues();
    for (let i = 1; i <= numSources; i++) totals[i] = 0;
    vals.forEach((_, idx) => {
      const sid = (idx % numSources) + 1;
      totals[sid]++;
    });
  } else {
    for (let i = 1; i <= numSources; i++) totals[i] = itemsPerSource;
  }
  return totals;
}

function applyPreset(key) {
  const cfg = PRESET_CONFIGS[key];
  if (!cfg) return;

  document.getElementById('input-sources').value = cfg.sources;
  document.getElementById('input-items').value = cfg.items;
  document.getElementById('input-workers').value = cfg.workers;
  document.getElementById('input-queue').value = cfg.queue;
  document.getElementById('input-intervals').value = cfg.intervals;
  document.getElementById('input-delay').value = cfg.delay;
  document.getElementById('input-target-tp').value = cfg.targetTp;
  document.getElementById('input-target-lat').value = cfg.targetLat;

  updateConfigReadouts();
  resetSystemState();
  logTimeline(`Loaded preset scenario: [${key.toUpperCase()}]`, "sys");
}

function updateConfigReadouts() {
  const s = document.getElementById('input-sources').value;
  const it = document.getElementById('input-items').value;
  const w = document.getElementById('input-workers').value;
  const q = document.getElementById('input-queue').value;
  const d = document.getElementById('input-delay').value;
  const tp = document.getElementById('input-target-tp').value;
  const lat = document.getElementById('input-target-lat').value;

  document.getElementById('label-sources').textContent = s;
  document.getElementById('label-items').textContent = it;
  document.getElementById('label-workers').textContent = w;
  document.getElementById('label-queue').textContent = q;
  document.getElementById('label-delay').textContent = `${parseFloat(d).toFixed(2)}s`;

  document.getElementById('badge-throughput').textContent = `TARGET: ${parseFloat(tp).toFixed(1)}`;
  document.getElementById('badge-latency').textContent = `TARGET: < ${parseFloat(lat).toFixed(0)} ms`;

  if (inputMode === 'custom') {
    const customVals = parseCustomValues();
    expectedTotalItems = customVals.length;
    const countBadge = document.getElementById('custom-input-count-badge');
    if (countBadge) countBadge.textContent = `${customVals.length} CUSTOM ITEMS`;
  } else {
    expectedTotalItems = parseInt(s) * parseInt(it);
  }
  document.getElementById('badge-processed-count').textContent = `0 / ${expectedTotalItems} ITEMS`;

  document.getElementById('producers-count-badge').textContent = `${s} ACTIVE`;
  document.getElementById('workers-count-badge').textContent = `${w} ACTIVE`;
  document.getElementById('queue-slots-badge').textContent = `MAX: ${q}`;

  renderVisualPipeline();
}

// ----------------------------------------------------------------------------
// 6. PIPELINE VISUALIZATION RENDERERS
// ----------------------------------------------------------------------------
function renderVisualPipeline() {
  const numSources = parseInt(document.getElementById('input-sources').value);
  const itemsPerSource = parseInt(document.getElementById('input-items').value);
  const numWorkers = parseInt(document.getElementById('input-workers').value);
  const queueMax = parseInt(document.getElementById('input-queue').value);
  const sourceTotals = getSourceTotals(numSources, itemsPerSource);

  // Render Producers
  const prodContainer = document.getElementById('producers-container');
  if (prodContainer) {
    prodContainer.innerHTML = '';
    for (let i = 1; i <= numSources; i++) {
      const state = producerStates[i] || { status: 'idle', count: 0, total: sourceTotals[i] ?? itemsPerSource };
      prodContainer.innerHTML += `
        <div id="producer-card-${i}" class="bg-slate-950/80 border border-slate-800 rounded-lg p-3 thread-card-transition">
          <div class="flex items-center justify-between text-xs">
            <span class="font-bold font-mono text-cyan-300 flex items-center gap-1.5">
              <span class="w-2 h-2 rounded-full bg-cyan-400"></span> Source-${i}
            </span>
            <span id="prod-status-${i}" class="px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-slate-800 text-slate-400">
              ${state.status.toUpperCase()}
            </span>
          </div>
          <div class="flex items-center justify-between text-[11px] text-slate-400 mt-2 font-mono">
            <span>Item: <strong id="prod-seq-${i}" class="text-slate-200">${state.count}</strong> / ${state.total}</span>
            <span id="prod-detail-${i}" class="text-[10px] text-slate-500">Wait: -</span>
          </div>
          <div class="w-full bg-slate-800 h-1 rounded-full mt-2 overflow-hidden">
            <div id="prod-progress-${i}" class="bg-cyan-500 h-full w-0 transition-all duration-150"></div>
          </div>
        </div>
      `;
    }
  }

  // Render Queue Slots
  renderQueueSlots(queueMax);

  // Render Workers
  const workContainer = document.getElementById('workers-container');
  if (workContainer) {
    workContainer.innerHTML = '';
    for (let j = 1; j <= numWorkers; j++) {
      const state = workerStates[j] || { status: 'idle', current: null, count: 0 };
      workContainer.innerHTML += `
        <div id="worker-card-${j}" class="bg-slate-950/80 border border-slate-800 rounded-lg p-3 thread-card-transition">
          <div class="flex items-center justify-between text-xs">
            <span class="font-bold font-mono text-indigo-300 flex items-center gap-1.5">
              <span class="w-2 h-2 rounded-full bg-indigo-400"></span> Worker-${j}
            </span>
            <span id="worker-status-${j}" class="px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-slate-800 text-slate-400">
              ${state.status.toUpperCase()}
            </span>
          </div>
          <div class="flex items-center justify-between text-[11px] text-slate-400 mt-2 font-mono">
            <span id="worker-task-${j}">Idle</span>
            <span>Done: <strong id="worker-count-${j}" class="text-slate-200">${state.count}</strong></span>
          </div>
          <div class="w-full bg-slate-800 h-1 rounded-full mt-2 overflow-hidden">
            <div id="worker-progress-${j}" class="bg-indigo-500 h-full w-0 transition-all duration-150"></div>
          </div>
        </div>
      `;
    }
  }
}

function renderQueueSlots(maxSlots) {
  const container = document.getElementById('queue-slots-container');
  if (!container) return;
  container.innerHTML = '';

  for (let k = 0; k < maxSlots; k++) {
    const item = currentQueue[k];
    if (item) {
      container.innerHTML += `
        <div class="bg-amber-500/10 border border-amber-500/30 rounded px-2.5 py-1.5 flex items-center justify-between text-xs font-mono text-amber-200 animate-pulse">
          <span class="flex items-center gap-1.5 font-bold">
            <span class="w-1.5 h-1.5 rounded-full bg-amber-400"></span>
            Slot #${k+1}: [S${item.source}:#${item.sequence}]
          </span>
          <span class="text-[10px] bg-amber-500/20 px-1.5 py-0.5 rounded text-amber-300">
            val: ${item.value}
          </span>
        </div>
      `;
    } else {
      container.innerHTML += `
        <div class="border border-dashed border-slate-800 rounded px-2.5 py-1.5 flex items-center justify-between text-xs font-mono text-slate-600">
          <span>Slot #${k+1}: [EMPTY]</span>
          <span class="text-[10px] text-slate-700">Free</span>
        </div>
      `;
    }
  }

  const qSize = currentQueue.length;
  const pct = Math.min(100, Math.round((qSize / maxSlots) * 100));
  document.getElementById('queue-occupancy-text').textContent = `${qSize} / ${maxSlots} (${pct}%)`;
  document.getElementById('queue-occupancy-bar').style.width = `${pct}%`;
  document.getElementById('badge-qsize').textContent = `${qSize} / ${maxSlots} SLOTS`;
  document.getElementById('metric-queue-pct').innerHTML = `${pct}% <span class="text-xs font-normal text-slate-400 font-sans">capacity</span>`;

  const bpStatus = document.getElementById('status-backpressure');
  if (pct >= 100) {
    bpStatus.textContent = "QUEUE FULL (BLOCKED)";
    bpStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-rose-500/20 text-rose-400 border border-rose-500/30 animate-pulse";
  } else if (pct >= 70) {
    bpStatus.textContent = "HEAVY LOAD";
    bpStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-amber-500/20 text-amber-400";
  } else {
    bpStatus.textContent = "NORMAL";
    bpStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-slate-800 text-slate-400";
  }
}

// ----------------------------------------------------------------------------
// 7. SIMULATION CONTROLLER (START / STOP / RESET)
// ----------------------------------------------------------------------------
function toggleSimulation() {
  if (isRunning) {
    stopSimulation();
  } else {
    startSimulation();
  }
}

function startSimulation() {
  resetSystemState();
  isRunning = true;
  simStartTime = performance.now();

  const runBtn = document.getElementById('btn-run');
  if (runBtn) {
    runBtn.className = "bg-rose-600 hover:bg-rose-500 text-white font-medium text-xs px-4 py-1.5 rounded-lg shadow-lg flex items-center gap-1.5";
    document.getElementById('run-btn-label').textContent = "Stop Simulation";
    document.getElementById('run-icon').innerHTML = `<path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M21 12a9 9 0 11-18 0 9 9 0 0118 0z"/><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 10a1 1 0 011-1h4a1 1 0 011 1v4a1 1 0 01-1 1h-4a1 1 0 01-1-1v-4z"/>`;
  }

  logTimeline("▶ Multi-threaded simulation initiated.", "sys");

  if (engineMode === 'backend') {
    startBackendSSE();
  } else {
    startBrowserSimulation();
  }
}

function stopSimulation() {
  isRunning = false;
  if (sseEventSource) {
    sseEventSource.close();
    sseEventSource = null;
  }
  if (browserSimTimer) {
    clearInterval(browserSimTimer);
    browserSimTimer = null;
  }

  const runBtn = document.getElementById('btn-run');
  if (runBtn) {
    runBtn.className = "bg-emerald-600 hover:bg-emerald-500 text-white font-medium text-xs px-4 py-1.5 rounded-lg shadow-lg flex items-center gap-1.5";
    document.getElementById('run-btn-label').textContent = "Run Simulation";
    document.getElementById('run-icon').innerHTML = `<path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M14.752 11.168l-3.197-2.132A1 1 0 0010 9.87v4.263a1 1 0 001.555.832l3.197-2.132a1 1 0 000-1.664z"></path><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M21 12a9 9 0 11-18 0 9 9 0 0118 0z"></path>`;
  }
  logTimeline("⏹ Simulation halted.", "sys");
}

function resetSystemState() {
  if (isRunning) stopSimulation();

  processedResults = [];
  simulationErrors = [];
  currentQueue = [];
  activeLockHolder = null;
  producerStates = {};
  workerStates = {};

  const tbody = document.getElementById('results-table-body');
  if (tbody) {
    tbody.innerHTML = `
      <tr>
        <td colspan="9" class="text-center py-8 text-slate-500 font-sans">
          No data processed yet. Click "Run Simulation" above to execute threads.
        </td>
      </tr>
    `;
  }
  document.getElementById('results-tab-count').textContent = "0";
  document.getElementById('events-tab-count').textContent = "0";

  document.getElementById('metric-throughput').innerHTML = `0.00 <span class="text-xs font-normal text-slate-400 font-sans">items/s</span>`;
  document.getElementById('status-throughput').textContent = "PENDING";
  document.getElementById('status-throughput').className = "text-xs font-bold px-2 py-0.5 rounded bg-slate-800 text-slate-400";
  document.getElementById('bar-throughput').style.width = '0%';

  document.getElementById('metric-latency').innerHTML = `0.0 <span class="text-xs font-normal text-slate-400 font-sans">ms</span>`;
  document.getElementById('status-latency').textContent = "PENDING";
  document.getElementById('status-latency').className = "text-xs font-bold px-2 py-0.5 rounded bg-slate-800 text-slate-400";
  document.getElementById('bar-latency').style.width = '0%';

  document.getElementById('metric-integrity').innerHTML = `100% <span class="text-xs font-normal text-slate-400 font-sans">valid math (x²)</span>`;
  const intStatus = document.getElementById('status-integrity');
  intStatus.textContent = "PASS";
  intStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/20";
  document.getElementById('metric-errors').textContent = "0";
  document.getElementById('metric-runtime').textContent = "Elapsed: 0.00s";

  setLockState(false, null);
  updateConfigReadouts();
}

// ----------------------------------------------------------------------------
// 8. SSE BACKEND STREAM CONSUMER
// ----------------------------------------------------------------------------
function startBackendSSE() {
  const payload = {
    num_sources: parseInt(document.getElementById('input-sources').value),
    items_per_source: parseInt(document.getElementById('input-items').value),
    worker_count: parseInt(document.getElementById('input-workers').value),
    queue_size: parseInt(document.getElementById('input-queue').value),
    processing_delay: parseFloat(document.getElementById('input-delay').value),
    target_throughput: parseFloat(document.getElementById('input-target-tp').value),
    target_avg_latency_ms: parseFloat(document.getElementById('input-target-lat').value),
    source_intervals: document.getElementById('input-intervals').value.split(',').map(x => parseFloat(x.trim()) || 0.1)
  };

  const params = new URLSearchParams({
    num_sources: payload.num_sources,
    items_per_source: payload.items_per_source,
    worker_count: payload.worker_count,
    queue_size: payload.queue_size,
    processing_delay: payload.processing_delay,
    target_throughput: payload.target_throughput,
    target_avg_latency_ms: payload.target_avg_latency_ms,
    source_intervals: document.getElementById('input-intervals').value
  });

  if (inputMode === 'custom') {
    const customVals = parseCustomValues();
    if (customVals.length === 0) {
      logTimeline("⚠ Custom Input mode selected, but no values were entered.", "alert");
      stopSimulation();
      return;
    }
    params.set('custom_values', customVals.join(','));
  }

  sseEventSource = new EventSource(`/api/run?${params.toString()}`);

  sseEventSource.onmessage = (e) => {
    try {
      const event = JSON.parse(e.data);
      handleSimulationEvent(event);
    } catch (err) {
      console.error("SSE parse error", err);
    }
  };

  sseEventSource.addEventListener('done', () => {
    logTimeline("✓ Python multithreaded run completed.", "sys");
    stopSimulation();
  });

  sseEventSource.onerror = (err) => {
    console.warn("SSE connection error. Falling back to browser simulation engine.", err);
    if (sseEventSource) {
      sseEventSource.close();
      sseEventSource = null;
    }
    setEngineMode('browser');
    startBrowserSimulation();
  };
}

// ----------------------------------------------------------------------------
// 9. CLIENT-SIDE SIMULATION ENGINE (BROWSER FALLBACK)
// ----------------------------------------------------------------------------
function startBrowserSimulation() {
  const numSources = parseInt(document.getElementById('input-sources').value);
  const itemsPerSource = parseInt(document.getElementById('input-items').value);
  const numWorkers = parseInt(document.getElementById('input-workers').value);
  const queueSize = parseInt(document.getElementById('input-queue').value);
  const processingDelay = parseFloat(document.getElementById('input-delay').value);
  const targetTp = parseFloat(document.getElementById('input-target-tp').value);
  const targetLat = parseFloat(document.getElementById('input-target-lat').value);

  const intervalStrings = document.getElementById('input-intervals').value.split(',');
  const intervals = [];
  for (let i = 0; i < numSources; i++) {
    intervals.push(parseFloat(intervalStrings[i]) || 0.10);
  }

  // Build per-source item lists
  const sourceItemsMap = {};
  const sourceTotals = {};
  for (let s = 1; s <= numSources; s++) sourceItemsMap[s] = [];

  if (inputMode === 'custom') {
    const customVals = parseCustomValues();
    if (customVals.length === 0) {
      logTimeline("⚠ Custom Input mode selected, but no values were entered.", "alert");
      stopSimulation();
      return;
    }
    customVals.forEach((val, idx) => {
      const sid = (idx % numSources) + 1;
      sourceItemsMap[sid].push(val);
    });
  } else {
    for (let s = 1; s <= numSources; s++) {
      for (let seq = 1; seq <= itemsPerSource; seq++) {
        sourceItemsMap[s].push(s * 10 + seq);
      }
    }
  }

  let totalExpected = 0;
  for (let s = 1; s <= numSources; s++) {
    sourceTotals[s] = sourceItemsMap[s].length;
    totalExpected += sourceItemsMap[s].length;
  }

  handleSimulationEvent({
    type: 'system_start',
    timestamp: 0,
    data: {
      num_sources: numSources,
      items_per_source: itemsPerSource,
      total_expected: totalExpected,
      source_totals: sourceTotals,
      worker_count: numWorkers,
      queue_size: queueSize,
      processing_delay: processingDelay,
      target_throughput: targetTp,
      target_avg_latency_ms: targetLat,
      custom_mode: inputMode === 'custom'
    }
  });

  const simQueue = [];
  let stopSignalsQueued = false;
  const STOP_SIGNAL = '__STOP__';
  let workersActive = numWorkers;
  let producersActive = numSources;
  let completedCount = 0;

  // Start producers
  for (let s = 1; s <= numSources; s++) {
    const sourceId = s;
    const assignedItems = sourceItemsMap[sourceId];
    handleSimulationEvent({ type: 'producer_start', timestamp: 0, data: { source_id: sourceId, total_items: assignedItems.length } });

    let seq = 1;
    function produceStep() {
      if (!isRunning) return;
      if (seq > assignedItems.length) {
        producersActive--;
        handleSimulationEvent({ type: 'producer_done', timestamp: (performance.now() - simStartTime)/1000, data: { source_id: sourceId, total_items: assignedItems.length } });
        if (producersActive === 0) {
          handleSimulationEvent({ type: 'all_producers_joined', timestamp: (performance.now() - simStartTime)/1000, data: { queue_size_remaining: simQueue.length } });
          if (simQueue.length === 0 && !stopSignalsQueued && completedCount >= expectedTotalItems) {
            stopSignalsQueued = true;
            handleSimulationEvent({ type: 'sending_stop_signals', timestamp: (performance.now() - simStartTime)/1000, data: { worker_count: numWorkers } });
            for (let k = 0; k < numWorkers; k++) simQueue.push(STOP_SIGNAL);
          }
        }
        return;
      }

      const currentSeq = seq;
      const currentVal = assignedItems[currentSeq - 1];
      handleSimulationEvent({
        type: 'producer_waiting',
        timestamp: (performance.now() - simStartTime)/1000,
        data: { source_id: sourceId, sequence: currentSeq, interval: intervals[sourceId - 1] }
      });

      setTimeout(() => {
        if (!isRunning) return;
        const item = {
          source: sourceId,
          sequence: currentSeq,
          value: currentVal,
          created_at: performance.now()
        };

        if (simQueue.length >= queueSize) {
          handleSimulationEvent({
            type: 'queue_full_blocked',
            timestamp: (performance.now() - simStartTime)/1000,
            data: { source_id: sourceId, item: item, current_qsize: simQueue.length, maxsize: queueSize }
          });
        }

        simQueue.push(item);
        handleSimulationEvent({
          type: 'item_enqueued',
          timestamp: (performance.now() - simStartTime)/1000,
          data: { source_id: sourceId, item: item, current_qsize: simQueue.length, maxsize: queueSize }
        });

        seq++;
        produceStep();
      }, intervals[sourceId - 1] * 1000);
    }

    produceStep();
  }

  // Start workers
  for (let w = 1; w <= numWorkers; w++) {
    const workerId = w;
    const workerName = `Worker-${workerId}`;
    handleSimulationEvent({ type: 'worker_start', timestamp: 0, data: { worker_id: workerId, worker_name: workerName } });

    function workerLoop() {
      if (!isRunning) return;

      handleSimulationEvent({
        type: 'worker_waiting',
        timestamp: (performance.now() - simStartTime)/1000,
        data: { worker_id: workerId, worker_name: workerName, current_qsize: simQueue.length }
      });

      if (simQueue.length > 0) {
        const item = simQueue.shift();

        if (item === STOP_SIGNAL) {
          handleSimulationEvent({
            type: 'worker_stop_signal',
            timestamp: (performance.now() - simStartTime)/1000,
            data: { worker_id: workerId, worker_name: workerName }
          });
          workersActive--;
          if (workersActive === 0) {
            finalizeSimulation();
          }
          return;
        }

        const procStart = performance.now();
        handleSimulationEvent({
          type: 'worker_processing_start',
          timestamp: (performance.now() - simStartTime)/1000,
          data: {
            worker_id: workerId,
            worker_name: workerName,
            item: item,
            input: item.value,
            delay: processingDelay,
            current_qsize: simQueue.length
          }
        });

        setTimeout(() => {
          if (!isRunning) return;
          const finished = performance.now();

          if (typeof item.value !== 'number' || !Number.isFinite(item.value)) {
            const errMsg = `Source ${item.source}, item ${item.sequence}: Input '${item.value}' must be numeric`;
            completedCount++;
            handleSimulationEvent({
              type: 'worker_error',
              timestamp: (performance.now() - simStartTime)/1000,
              data: { worker_id: workerId, worker_name: workerName, error: errMsg }
            });

            if (producersActive === 0 && simQueue.length === 0 && !stopSignalsQueued && completedCount >= expectedTotalItems) {
              stopSignalsQueued = true;
              handleSimulationEvent({ type: 'sending_stop_signals', timestamp: (performance.now() - simStartTime)/1000, data: { worker_count: numWorkers } });
              for (let k = 0; k < numWorkers; k++) simQueue.push(STOP_SIGNAL);
            }

            setTimeout(workerLoop, 10);
            return;
          }

          const output = item.value * item.value;
          const row = {
            source: item.source,
            sequence: item.sequence,
            input: item.value,
            output: output,
            worker: workerName,
            processing_ms: finished - procStart,
            latency_ms: finished - item.created_at
          };

          handleSimulationEvent({ type: 'lock_acquire_requested', timestamp: (performance.now() - simStartTime)/1000, data: { worker_id: workerId, worker_name: workerName } });
          handleSimulationEvent({ type: 'lock_acquired', timestamp: (performance.now() - simStartTime)/1000, data: { worker_id: workerId, worker_name: workerName } });
          
          setTimeout(() => {
            handleSimulationEvent({ type: 'lock_released', timestamp: (performance.now() - simStartTime)/1000, data: { worker_id: workerId, worker_name: workerName } });
            completedCount++;
            handleSimulationEvent({
              type: 'worker_item_finished',
              timestamp: (performance.now() - simStartTime)/1000,
              data: { worker_id: workerId, worker_name: workerName, row: row, total_results: processedResults.length + 1 }
            });

            if (producersActive === 0 && simQueue.length === 0 && !stopSignalsQueued && completedCount >= expectedTotalItems) {
              stopSignalsQueued = true;
              handleSimulationEvent({ type: 'sending_stop_signals', timestamp: (performance.now() - simStartTime)/1000, data: { worker_count: numWorkers } });
              for (let k = 0; k < numWorkers; k++) {
                simQueue.push(STOP_SIGNAL);
              }
            }

            setTimeout(workerLoop, 10);
          }, 15);

        }, processingDelay * 1000);

      } else {
        setTimeout(workerLoop, 20);
      }
    }

    setTimeout(workerLoop, 50);
  }

  function finalizeSimulation() {
    const elapsed = (performance.now() - simStartTime) / 1000;
    const count = processedResults.length;
    const avgProc = count ? processedResults.reduce((a, b) => a + b.processing_ms, 0) / count : 0;
    const avgLat = count ? processedResults.reduce((a, b) => a + b.latency_ms, 0) / count : 0;
    const tp = elapsed > 0 ? count / elapsed : 0;

    const metrics = {
      workers: numWorkers,
      sources: numSources,
      items_per_source: itemsPerSource,
      expected_count: expectedTotalItems,
      processed: count,
      errors_count: simulationErrors.length,
      seconds: elapsed,
      throughput: tp,
      target_throughput: targetTp,
      throughput_pass: tp >= targetTp,
      processing_ms: avgProc,
      latency_ms: avgLat,
      target_avg_latency_ms: targetLat,
      latency_pass: avgLat <= targetLat,
      integrity: count === expectedTotalItems && simulationErrors.length === 0
    };

    handleSimulationEvent({
      type: 'system_finished',
      timestamp: elapsed,
      data: { metrics: metrics, results_count: count }
    });

    stopSimulation();
  }
}

// ----------------------------------------------------------------------------
// 10. EVENT DISPATCHER & STATE MACHINE
// ----------------------------------------------------------------------------
function handleSimulationEvent(event) {
  const type = event.type;
  const d = event.data || {};

  switch (type) {
    case 'system_start':
      expectedTotalItems = d.total_expected || (d.num_sources * d.items_per_source);
      document.getElementById('badge-processed-count').textContent = `0 / ${expectedTotalItems} ITEMS`;
      logTimeline(`System started. Expected: ${expectedTotalItems} items across ${d.num_sources} sources and ${d.worker_count} workers.`, "sys");
      break;

    case 'producer_start':
      producerStates[d.source_id] = {
        status: 'running',
        count: 0,
        total: d.total_items !== undefined ? d.total_items : parseInt(document.getElementById('input-items').value)
      };
      updateProducerUI(d.source_id, 'ACTIVE', 0, 'Ready');
      logTimeline(`[Source-${d.source_id}] Thread started.`, "prod");
      break;

    case 'producer_waiting':
      updateProducerUI(d.source_id, 'WAITING', d.sequence - 1, `Wait: ${(d.interval*1000).toFixed(0)}ms`);
      break;

    case 'queue_full_blocked':
      updateProducerUI(d.source_id, 'BLOCKED (QUEUE FULL)', d.item.sequence - 1, 'Waiting for free slot');
      logTimeline(`🛑 [Source-${d.source_id}] BLOCKED on put() — Queue full (${d.current_qsize}/${d.maxsize})`, "alert");
      break;

    case 'item_enqueued':
      currentQueue.push(d.item);
      renderQueueSlots(parseInt(document.getElementById('input-queue').value));
      updateProducerUI(d.source_id, 'PRODUCING', d.item.sequence, `Pushed item ${d.item.sequence}`);
      logTimeline(`[Source-${d.source_id}] Enqueued item #${d.item.sequence} (val: ${d.item.value}) -> Queue: ${d.current_qsize}/${d.maxsize}`, "prod");
      break;

    case 'producer_done':
      const doneTotal = producerStates[d.source_id]?.total ?? parseInt(document.getElementById('input-items').value);
      updateProducerUI(d.source_id, 'FINISHED', doneTotal, 'All items generated');
      logTimeline(`✓ [Source-${d.source_id}] Finished generating items. Joining thread.`, "prod");
      break;

    case 'worker_start':
      workerStates[d.worker_id] = { status: 'waiting', current: null, count: 0 };
      updateWorkerUI(d.worker_id, 'WAITING', 'Waiting for queue data', 0);
      logTimeline(`[${d.worker_name}] Thread started.`, "work");
      break;

    case 'worker_waiting':
      updateWorkerUI(d.worker_id, 'WAITING', 'Blocked on queue.get()', workerStates[d.worker_id]?.count || 0);
      break;

    case 'worker_processing_start':
      if (currentQueue.length > 0) {
        currentQueue.shift();
        renderQueueSlots(parseInt(document.getElementById('input-queue').value));
      }
      updateWorkerUI(d.worker_id, 'PROCESSING', `Task S${d.item.source}:#${d.item.sequence} (${d.input}²)`, workerStates[d.worker_id]?.count || 0, d.delay);
      logTimeline(`[${d.worker_name}] Dequeued item S${d.item.source}:#${d.item.sequence} (input: ${d.input}). Simulating ${d.delay}s I/O.`, "work");
      break;

    case 'lock_acquire_requested':
      break;

    case 'lock_acquired':
      setLockState(true, d.worker_name);
      break;

    case 'lock_released':
      setLockState(false, null);
      break;

    case 'worker_item_finished':
      processedResults.push(d.row);
      if (workerStates[d.worker_id]) workerStates[d.worker_id].count++;
      updateWorkerUI(d.worker_id, 'WAITING', 'Task done', workerStates[d.worker_id]?.count || 0);
      appendResultTableRow(d.row);
      updateMetricsLive();
      logTimeline(`[${d.worker_name}] Completed item S${d.row.source}:#${d.row.sequence} -> ${d.row.input}² = ${d.row.output} (Latency: ${d.row.latency_ms.toFixed(1)}ms)`, "work");
      break;

    case 'worker_error':
      simulationErrors.push(d.error);
      updateWorkerUI(d.worker_id, 'WAITING', 'Handled error', workerStates[d.worker_id]?.count || 0);
      document.getElementById('metric-errors').textContent = simulationErrors.length;
      document.getElementById('status-integrity').textContent = "FAIL";
      document.getElementById('status-integrity').className = "text-xs font-bold px-2 py-0.5 rounded bg-rose-500/20 text-rose-400 border border-rose-500/30";
      logTimeline(`⚠ [${d.worker_name}] Exception caught safely: ${d.error}`, "alert");
      break;

    case 'worker_stop_signal':
      updateWorkerUI(d.worker_id, 'TERMINATED', 'Poison pill received', workerStates[d.worker_id]?.count || 0);
      logTimeline(`[${d.worker_name}] Received stop_signal (Poison Pill). Exiting gracefully.`, "term");
      break;

    case 'system_finished':
      const m = d.metrics;
      logTimeline(`★ SYSTEM COMPLETE: Throughput: ${m.throughput.toFixed(2)} items/s | Latency: ${m.latency_ms.toFixed(1)}ms | Integrity: ${m.integrity ? 'PASS' : 'FAIL'}`, "sys");
      finalizeMetricsUI(m);
      break;
  }
}

// ----------------------------------------------------------------------------
// 11. UI STATE UPDATE HELPERS
// ----------------------------------------------------------------------------
function updateProducerUI(id, status, count, detail) {
  const card = document.getElementById(`producer-card-${id}`);
  const st = document.getElementById(`prod-status-${id}`);
  const sq = document.getElementById(`prod-seq-${id}`);
  const dt = document.getElementById(`prod-detail-${id}`);
  const pr = document.getElementById(`prod-progress-${id}`);
  if (!st) return;

  st.textContent = status;
  sq.textContent = count;
  dt.textContent = detail;

  const total = producerStates[id]?.total ?? parseInt(document.getElementById('input-items').value);
  const pct = total > 0 ? Math.min(100, Math.round((count / total) * 100)) : 100;
  pr.style.width = `${pct}%`;

  if (status.includes('BLOCKED')) {
    st.className = "px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-rose-500/20 text-rose-400 border border-rose-500/30 animate-pulse";
    card.className = "bg-slate-950/80 border border-rose-500/40 rounded-lg p-3 thread-card-transition";
  } else if (status === 'FINISHED') {
    st.className = "px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-emerald-500/20 text-emerald-400";
    card.className = "bg-slate-950/80 border border-slate-800 rounded-lg p-3 opacity-75 thread-card-transition";
  } else {
    st.className = "px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-cyan-500/10 text-cyan-400 border border-cyan-500/20";
    card.className = "bg-slate-950/80 border border-slate-800 rounded-lg p-3 thread-card-transition";
  }
}

function updateWorkerUI(id, status, task, count, delaySec) {
  const card = document.getElementById(`worker-card-${id}`);
  const st = document.getElementById(`worker-status-${id}`);
  const tk = document.getElementById(`worker-task-${id}`);
  const cn = document.getElementById(`worker-count-${id}`);
  const pr = document.getElementById(`worker-progress-${id}`);
  if (!st) return;

  st.textContent = status;
  tk.textContent = task;
  cn.textContent = count;

  if (status === 'PROCESSING') {
    st.className = "px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-indigo-500/20 text-indigo-300 border border-indigo-500/30 animate-pulse";
    card.className = "bg-slate-950/80 border border-indigo-500/40 rounded-lg p-3 shadow-md shadow-indigo-500/10 thread-card-transition";
    pr.style.width = '100%';
    pr.style.transitionDuration = `${(delaySec || 0.1)}s`;
  } else if (status === 'TERMINATED') {
    st.className = "px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-slate-800 text-slate-500";
    card.className = "bg-slate-950/80 border border-slate-800 rounded-lg p-3 opacity-60 thread-card-transition";
    pr.style.width = '0%';
  } else {
    st.className = "px-2 py-0.5 rounded text-[10px] font-mono font-semibold bg-slate-800 text-slate-400";
    card.className = "bg-slate-950/80 border border-slate-800 rounded-lg p-3 thread-card-transition";
    pr.style.width = '0%';
    pr.style.transitionDuration = '0.1s';
  }
}

function setLockState(isLocked, holderName) {
  const box = document.getElementById('lock-icon-box');
  const badge = document.getElementById('lock-status-badge');
  const text = document.getElementById('lock-holder-text');
  const ping = document.getElementById('lock-activity-ping');

  if (isLocked) {
    box.className = "w-8 h-8 rounded-lg bg-rose-500/20 border border-rose-500/40 flex items-center justify-center text-rose-400 animate-pulse";
    badge.className = "text-[9px] font-mono px-1.5 py-0.2 rounded bg-rose-500/20 text-rose-300";
    badge.textContent = `LOCKED by ${holderName}`;
    text.textContent = `Acquired lock. Writing output to shared results array safely.`;
    ping.className = "w-2.5 h-2.5 rounded-full bg-rose-500 animate-ping";
  } else {
    box.className = "w-8 h-8 rounded-lg bg-emerald-500/10 border border-emerald-500/30 flex items-center justify-center text-emerald-400";
    badge.className = "text-[9px] font-mono px-1.5 py-0.2 rounded bg-emerald-500/20 text-emerald-300";
    badge.textContent = "UNLOCKED";
    text.textContent = `results_lock is free. Ready for concurrent worker writes.`;
    ping.className = "w-2.5 h-2.5 rounded-full bg-emerald-400";
  }
}

// ----------------------------------------------------------------------------
// 12. RESULTS TABLE & METRICS CALCULATION
// ----------------------------------------------------------------------------
function appendResultTableRow(row) {
  const tbody = document.getElementById('results-table-body');
  if (processedResults.length === 1) {
    tbody.innerHTML = '';
  }

  const isMathCorrect = (row.input * row.input) === row.output;

  const tr = document.createElement('tr');
  tr.className = "hover:bg-slate-800/40 transition-colors";
  tr.innerHTML = `
    <td class="py-2 px-3 text-slate-500">${processedResults.length}</td>
    <td class="py-2 px-3 text-cyan-400 font-bold">Source-${row.source}</td>
    <td class="py-2 px-3 text-slate-300">#${row.sequence}</td>
    <td class="py-2 px-3 font-mono text-indigo-300">${row.input}</td>
    <td class="py-2 px-3 font-mono font-bold text-white">${row.output}</td>
    <td class="py-2 px-3 text-indigo-400">${row.worker}</td>
    <td class="py-2 px-3 text-slate-400">${row.processing_ms.toFixed(1)} ms</td>
    <td class="py-2 px-3 font-bold ${row.latency_ms > 500 ? 'text-amber-400' : 'text-emerald-400'}">${row.latency_ms.toFixed(1)} ms</td>
    <td class="py-2 px-3 text-center">
      ${isMathCorrect ? '<span class="text-emerald-400 font-bold">✓ PASS</span>' : '<span class="text-rose-400 font-bold">✗ FAIL</span>'}
    </td>
  `;
  tbody.prepend(tr);

  document.getElementById('results-tab-count').textContent = processedResults.length;
  document.getElementById('badge-processed-count').textContent = `${processedResults.length} / ${expectedTotalItems} ITEMS`;
}

function updateMetricsLive() {
  const count = processedResults.length;
  const elapsed = Math.max(0.001, (performance.now() - simStartTime) / 1000);
  const tp = count / elapsed;

  const avgLat = processedResults.reduce((a, b) => a + b.latency_ms, 0) / count;
  const targetTp = parseFloat(document.getElementById('input-target-tp').value);
  const targetLat = parseFloat(document.getElementById('input-target-lat').value);

  document.getElementById('metric-throughput').innerHTML = `${tp.toFixed(2)} <span class="text-xs font-normal text-slate-400 font-sans">items/s</span>`;
  const tpStatus = document.getElementById('status-throughput');
  if (tp >= targetTp) {
    tpStatus.textContent = "PASS";
    tpStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-emerald-500/20 text-emerald-400 border border-emerald-500/30";
  } else {
    tpStatus.textContent = "FAIL";
    tpStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-rose-500/20 text-rose-400 border border-rose-500/30";
  }
  document.getElementById('bar-throughput').style.width = `${Math.min(100, (tp / targetTp) * 100)}%`;

  document.getElementById('metric-latency').innerHTML = `${avgLat.toFixed(1)} <span class="text-xs font-normal text-slate-400 font-sans">ms</span>`;
  const latStatus = document.getElementById('status-latency');
  if (avgLat <= targetLat) {
    latStatus.textContent = "PASS";
    latStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-emerald-500/20 text-emerald-400 border border-emerald-500/30";
  } else {
    latStatus.textContent = "FAIL";
    latStatus.className = "text-xs font-bold px-2 py-0.5 rounded bg-amber-500/20 text-amber-400 border border-amber-500/30";
  }
  document.getElementById('bar-latency').style.width = `${Math.min(100, (avgLat / targetLat) * 100)}%`;

  document.getElementById('metric-runtime').textContent = `Elapsed: ${elapsed.toFixed(2)}s`;
}

function finalizeMetricsUI(m) {
  document.getElementById('metric-throughput').innerHTML = `${m.throughput.toFixed(2)} <span class="text-xs font-normal text-slate-400 font-sans">items/s</span>`;
  const tpStatus = document.getElementById('status-throughput');
  tpStatus.textContent = m.throughput_pass ? "PASS" : "FAIL";
  tpStatus.className = m.throughput_pass 
    ? "text-xs font-bold px-2 py-0.5 rounded bg-emerald-500/20 text-emerald-400 border border-emerald-500/30"
    : "text-xs font-bold px-2 py-0.5 rounded bg-rose-500/20 text-rose-400 border border-rose-500/30";

  document.getElementById('metric-latency').innerHTML = `${m.latency_ms.toFixed(1)} <span class="text-xs font-normal text-slate-400 font-sans">ms</span>`;
  const latStatus = document.getElementById('status-latency');
  latStatus.textContent = m.latency_pass ? "PASS" : "FAIL";
  latStatus.className = m.latency_pass 
    ? "text-xs font-bold px-2 py-0.5 rounded bg-emerald-500/20 text-emerald-400 border border-emerald-500/30"
    : "text-xs font-bold px-2 py-0.5 rounded bg-rose-500/20 text-rose-400 border border-rose-500/30";

  const intStatus = document.getElementById('status-integrity');
  intStatus.textContent = m.integrity ? "PASS" : "FAIL";
  intStatus.className = m.integrity
    ? "text-xs font-bold px-2 py-0.5 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/20"
    : "text-xs font-bold px-2 py-0.5 rounded bg-rose-500/20 text-rose-400 border border-rose-500/30";
  document.getElementById('metric-errors').textContent = m.errors_count;
  document.getElementById('metric-runtime').textContent = `Elapsed: ${m.seconds.toFixed(2)}s`;
}

// ----------------------------------------------------------------------------
// 13. LOGGING & TAB SWITCHING
// ----------------------------------------------------------------------------
function logTimeline(msg, category) {
  const container = document.getElementById('timeline-log-container');
  if (!container) return;
  const timeStr = new Date().toLocaleTimeString();
  let colorClass = "text-slate-300";
  if (category === "alert") colorClass = "text-rose-400 font-bold";
  if (category === "sys") colorClass = "text-cyan-400";
  if (category === "prod") colorClass = "text-cyan-300";
  if (category === "work") colorClass = "text-indigo-300";
  if (category === "term") colorClass = "text-pink-400 font-bold";

  const row = document.createElement('div');
  row.className = `flex items-start gap-2 py-0.5 ${colorClass}`;
  row.innerHTML = `<span class="text-slate-600 select-none">[${timeStr}]</span> <span>${msg}</span>`;

  container.prepend(row);
  const count = container.children.length;
  document.getElementById('events-tab-count').textContent = count;
}

function clearTimeline() {
  const container = document.getElementById('timeline-log-container');
  if (container) {
    container.innerHTML = '<div class="text-slate-500">Timeline cleared.</div>';
  }
  document.getElementById('events-tab-count').textContent = "0";
}

function switchTab(tabKey) {
  const tabs = ['results', 'timeline', 'concepts'];
  tabs.forEach(t => {
    const pane = document.getElementById(`tab-${t}`);
    const btn = document.getElementById(`tab-btn-${t}`);
    if (pane) pane.className = (t === tabKey) ? "p-4 block" : "p-4 hidden";
    if (btn) {
      if (t === tabKey) {
        btn.className = "py-3 px-4 font-semibold border-b-2 border-indigo-500 text-indigo-400 flex items-center gap-2";
      } else {
        btn.className = "py-3 px-4 font-medium text-slate-400 hover:text-slate-200 border-b-2 border-transparent flex items-center gap-2";
      }
    }
  });
}

// Start on DOM content loaded
window.addEventListener('DOMContentLoaded', init);
