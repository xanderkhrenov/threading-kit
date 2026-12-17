use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use thread_pool::ThreadPool;

const TASKS: usize = 1_000_000;
const MEASURED_RUNS: u32 = 19;

fn run(pool: &ThreadPool) -> Duration {
    let completed = Arc::new(AtomicUsize::new(0));
    let start = Instant::now();
    for _ in 0..TASKS {
        let completed = Arc::clone(&completed);
        pool.execute(move || {
            completed.fetch_add(1, Ordering::Relaxed);
        });
    }
    pool.wait();
    let elapsed = start.elapsed();
    assert_eq!(completed.load(Ordering::Relaxed), TASKS);
    elapsed
}

fn run_direct() -> Duration {
    let completed = AtomicUsize::new(0);
    let start = Instant::now();
    for _ in 0..TASKS {
        completed.fetch_add(1, Ordering::Relaxed);
    }
    let elapsed = start.elapsed();
    assert_eq!(completed.load(Ordering::Relaxed), TASKS);
    elapsed
}

fn compare(adaptive: &ThreadPool, threads: usize) {
    let fixed = ThreadPool::new(threads, threads);
    run(&fixed);
    run(adaptive);

    let mut fixed_time = Duration::ZERO;
    let mut adaptive_time = Duration::ZERO;
    for _ in 0..MEASURED_RUNS {
        fixed_time += run(&fixed);
        adaptive_time += run(adaptive);
    }

    let direct = run_direct();
    println!("Average of {MEASURED_RUNS} runs after warm-up, {TASKS} tasks per run");
    println!(
        "Fixed: {:.3?}, adaptive: {:.3?}",
        fixed_time / MEASURED_RUNS,
        adaptive_time / MEASURED_RUNS
    );
    println!("Direct execution (one run): {direct:.3?}");
}

fn main() {
    let mut args = env::args().skip(1).peekable();
    let benchmark = args.next_if(|arg| arg == "--compare").is_some();
    let mut limits = args.map(|arg| arg.parse::<usize>().expect("Invalid thread count"));
    let (min, max) = match limits.next() {
        Some(min) => (min, limits.next().unwrap_or(min)),
        None => (4, 16),
    };
    let pool = ThreadPool::new(min, max);
    if benchmark {
        compare(&pool, min);
    } else {
        let elapsed = run(&pool);
        println!("Tasks completed: {TASKS}/{TASKS}, elapsed: {elapsed:.3?}");
    }
    println!(
        "Threads: {} (min {min}, max {max}, peak {})",
        pool.thread_count(),
        pool.peak_thread_count()
    );
}
