use crossbeam_queue::SegQueue;
use std::cell::OnceCell;
use std::mem;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const CHECK_INTERVAL: Duration = Duration::from_millis(200);
const GROW_THRESHOLD: Duration = Duration::from_millis(300);
const BLOCKED_AFTER: Duration = Duration::from_millis(1500);
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_COMPENSATION_THREADS: usize = 2;
const LOCAL_BATCH: usize = 32;

type Job = Box<dyn FnOnce() + Send + 'static>;

thread_local! {
    static CURRENT: OnceCell<(Arc<Shared>, Arc<Worker>)> = const { OnceCell::new() };
}

#[derive(Default)]
struct Timing {
    started: Option<Instant>,
    average: Duration,
}

#[derive(Default)]
struct Worker {
    local: SegQueue<Job>,
    timing: Mutex<Timing>,
}

impl Worker {
    fn run_job(&self, job: Job) {
        let start = Instant::now();
        self.timing.lock().unwrap().started = Some(start);
        let _ = catch_unwind(AssertUnwindSafe(job));
        let elapsed = start.elapsed();

        let mut timing = self.timing.lock().unwrap();
        timing.started = None;
        timing.average = if timing.average.is_zero() {
            elapsed
        } else {
            (timing.average * 31 + elapsed) / 32
        };
    }

    fn estimated_cost(&self) -> Option<Duration> {
        let timing = self.timing.lock().unwrap();
        let running = timing
            .started
            .map_or(Duration::ZERO, |start| start.elapsed());
        (running < BLOCKED_AFTER).then_some(timing.average.max(running))
    }
}

#[derive(Default)]
struct State {
    workers: Vec<(Arc<Worker>, JoinHandle<()>)>,
    peak: usize,
    closing: bool,
}

impl State {
    fn steal_job(&self) -> Option<Job> {
        self.workers
            .iter()
            .find_map(|(worker, _)| worker.local.pop())
    }
}

#[derive(Default)]
struct Shared {
    global: SegQueue<Job>,
    pending: AtomicUsize,
    state: Mutex<State>,
    work_available: Condvar,
    idle: Condvar,
    control: Condvar,
    max_threads: usize,
}

impl Shared {
    fn is_idle(&self) -> bool {
        self.pending.load(Ordering::Acquire) == 0
    }

    fn enqueue(&self, queue: &SegQueue<Job>, job: Job) {
        let was_idle = self.pending.fetch_add(1, Ordering::Relaxed) == 0;
        queue.push(job);
        let _state = self.state.lock().unwrap();
        if was_idle {
            self.control.notify_one();
        }
        self.work_available.notify_one();
    }

    fn spawn_worker(self: &Arc<Self>, state: &mut State, temporary: bool) -> std::io::Result<()> {
        let worker = Arc::new(Worker::default());
        let pool = Arc::clone(self);
        let current = Arc::clone(&worker);
        let handle = thread::Builder::new().spawn(move || {
            CURRENT.with(|slot| {
                let (pool, worker) = slot.get_or_init(|| (pool, current));
                pool.run_worker(worker, temporary);
            });
        })?;
        state.workers.push((worker, handle));
        state.peak = state.peak.max(state.workers.len());
        Ok(())
    }

    fn run_worker(&self, worker: &Worker, temporary: bool) {
        let mut local_run = 0;
        while let Some(job) = self.next_job(worker, temporary, &mut local_run) {
            worker.run_job(job);
            if self.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
                let state = self.state.lock().unwrap();
                self.idle.notify_all();
                if state.closing {
                    self.control.notify_one();
                }
            }
        }
    }

    fn next_job(&self, worker: &Worker, temporary: bool, local_run: &mut usize) -> Option<Job> {
        if *local_run < LOCAL_BATCH
            && let Some(job) = worker.local.pop()
        {
            *local_run += 1;
            return Some(job);
        }
        *local_run = 0;
        self.global.pop().or_else(|| self.wait_for_job(temporary))
    }

    fn wait_for_job(&self, temporary: bool) -> Option<Job> {
        let mut state = self.state.lock().unwrap();
        let mut expired = false;
        loop {
            if let Some(job) = self.global.pop().or_else(|| state.steal_job()) {
                return Some(job);
            }
            if state.closing && self.is_idle() {
                return None;
            }
            if expired {
                let id = thread::current().id();
                state
                    .workers
                    .retain(|(_, handle)| handle.thread().id() != id);
                return None;
            }
            if temporary {
                let (next, timeout) = self
                    .work_available
                    .wait_timeout(state, IDLE_TIMEOUT)
                    .unwrap();
                state = next;
                expired = timeout.timed_out();
            } else {
                state = self.work_available.wait(state).unwrap();
            }
        }
    }

    fn should_grow(&self, state: &State) -> bool {
        let count = state.workers.len();
        if count >= self.max_threads.saturating_add(MAX_COMPENSATION_THREADS) {
            return false;
        }

        let mut active = 0;
        let mut total_cost = Duration::ZERO;
        let mut queued = self.global.len();
        for (worker, _) in &state.workers {
            queued += worker.local.len();
            if let Some(cost) = worker.estimated_cost() {
                active += 1;
                total_cost += cost;
            }
        }

        if queued == 0 {
            return false;
        }
        if active == 0 {
            return true;
        }

        let average = total_cost / active;
        let remaining = average.mul_f64(queued as f64 / active as f64);
        count < self.max_threads && remaining > GROW_THRESHOLD
    }

    fn monitor(self: &Arc<Self>) {
        let mut state = self.state.lock().unwrap();
        loop {
            if self.is_idle() {
                if state.closing {
                    break;
                }
                state = self.control.wait(state).unwrap();
                continue;
            }
            let (next, timeout) = self
                .control
                .wait_timeout_while(state, CHECK_INTERVAL, |state| {
                    !state.closing || !self.is_idle()
                })
                .unwrap();
            state = next;
            if timeout.timed_out() && self.should_grow(&state) {
                let _ = self.spawn_worker(&mut state, true);
            }
        }
        let workers = mem::take(&mut state.workers);
        drop(state);
        self.work_available.notify_all();
        for (_, handle) in workers {
            handle.join().unwrap();
        }
    }
}

pub struct ThreadPool {
    shared: Arc<Shared>,
    monitor: Option<JoinHandle<()>>,
}

impl ThreadPool {
    pub fn new(min_threads: usize, max_threads: usize) -> Self {
        assert!(min_threads > 0, "Thread count must be positive");
        assert!(min_threads <= max_threads, "Invalid thread limits");

        let shared = Arc::new(Shared {
            max_threads,
            ..Shared::default()
        });
        let manager = Arc::clone(&shared);
        let pool = Self {
            shared,
            monitor: Some(thread::spawn(move || manager.monitor())),
        };
        for _ in 0..min_threads {
            let result = pool
                .shared
                .spawn_worker(&mut pool.shared.state.lock().unwrap(), false);
            result.expect("Failed to start worker");
        }
        pool
    }

    pub fn thread_count(&self) -> usize {
        self.shared.state.lock().unwrap().workers.len()
    }

    pub fn peak_thread_count(&self) -> usize {
        self.shared.state.lock().unwrap().peak
    }

    pub fn execute(&self, job: impl FnOnce() + Send + 'static) {
        CURRENT.with(|slot| {
            let queue = match slot.get() {
                Some((pool, worker)) if Arc::ptr_eq(pool, &self.shared) => &worker.local,
                _ => &self.shared.global,
            };
            self.shared.enqueue(queue, Box::new(job));
        });
    }

    pub fn execute_global(&self, job: impl FnOnce() + Send + 'static) {
        self.shared.enqueue(&self.shared.global, Box::new(job));
    }

    fn is_current_worker(&self) -> bool {
        CURRENT.with(|slot| {
            slot.get()
                .is_some_and(|(pool, _)| Arc::ptr_eq(pool, &self.shared))
        })
    }

    pub fn wait(&self) {
        assert!(
            !self.is_current_worker(),
            "A worker cannot wait for its own pool"
        );
        let mut state = self.shared.state.lock().unwrap();
        while !self.shared.is_idle() {
            state = self.shared.idle.wait(state).unwrap();
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        self.shared.state.lock().unwrap().closing = true;
        self.shared.control.notify_one();
        if !self.is_current_worker() {
            self.monitor.take().unwrap().join().unwrap();
        }
    }
}
