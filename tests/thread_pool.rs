use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use thread_pool::ThreadPool;

fn run_batch(pool: &ThreadPool, tasks: usize, workers: usize) -> HashSet<thread::ThreadId> {
    let (started, ids) = mpsc::channel();
    let mut releases = Vec::new();
    for _ in 0..tasks {
        let started = started.clone();
        let (release, resume) = mpsc::channel::<()>();
        releases.push(release);
        pool.execute(move || {
            started.send(thread::current().id()).unwrap();
            let _ = resume.recv();
        });
    }

    let active = (0..workers)
        .map(|_| ids.recv_timeout(Duration::from_secs(2)).unwrap())
        .collect();
    assert_eq!(pool.thread_count(), workers);
    drop(releases);
    pool.wait();
    active
}

#[test]
fn reuses_all_workers_after_idle() {
    let pool = ThreadPool::new(4, 4);
    let first = run_batch(&pool, 4, 4);
    assert_eq!(first.len(), 4);
    assert_eq!(first, run_batch(&pool, 4, 4));
}

#[test]
fn wait_includes_running_tasks() {
    let pool = ThreadPool::new(1, 1);
    let (started, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    pool.execute(move || {
        started.send(()).unwrap();
        let _ = resume.recv();
    });
    ready.recv().unwrap();

    thread::scope(|scope| {
        let (done, finished) = mpsc::channel();
        let pool = &pool;
        scope.spawn(move || {
            pool.wait();
            done.send(()).unwrap();
        });
        let result = finished.recv_timeout(Duration::from_millis(50));
        release.send(()).unwrap();
        assert_eq!(result, Err(mpsc::RecvTimeoutError::Timeout));
        finished.recv_timeout(Duration::from_secs(2)).unwrap();
    });
}

#[test]
fn worker_cannot_wait_for_its_own_pool() {
    let pool = Arc::new(ThreadPool::new(1, 1));
    let nested = Arc::clone(&pool);
    let (tx, rx) = mpsc::channel();
    pool.execute(move || {
        let result = catch_unwind(AssertUnwindSafe(|| nested.wait()));
        tx.send(result.is_err()).unwrap();
    });
    assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
    pool.wait();
}

#[test]
fn worker_can_wait_for_another_pool() {
    let pool = ThreadPool::new(1, 1);
    let other = ThreadPool::new(1, 1);
    let (tx, rx) = mpsc::channel();
    pool.execute(move || {
        other.wait();
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(2)).unwrap();
}

#[test]
fn drop_finishes_queued_tasks() {
    let pool = ThreadPool::new(2, 4);
    let (tx, rx) = mpsc::channel();
    for i in 0..1000 {
        let tx = tx.clone();
        pool.execute(move || tx.send(i).unwrap());
    }
    drop(pool);
    let mut results: Vec<_> = rx.try_iter().collect();
    results.sort_unstable();
    assert_eq!(results, (0..1000).collect::<Vec<_>>());
}

#[test]
fn panic_does_not_kill_worker() {
    let pool = ThreadPool::new(1, 1);
    let (tx, rx) = mpsc::channel();
    pool.execute(|| panic!("test"));
    pool.execute(move || tx.send(()).unwrap());
    rx.recv_timeout(Duration::from_secs(2)).unwrap();
    pool.wait();
}

#[test]
#[should_panic(expected = "Thread count must be positive")]
fn rejects_zero_workers() {
    ThreadPool::new(0, 4);
}

#[test]
#[should_panic(expected = "Invalid thread limits")]
fn rejects_inverted_limits() {
    ThreadPool::new(4, 2);
}

#[test]
fn grows_to_limit_and_shrinks_after_idle() {
    let pool = ThreadPool::new(1, 3);
    assert_eq!(pool.thread_count(), 1);
    assert_eq!(run_batch(&pool, 4, 3).len(), 3);

    let deadline = Instant::now() + Duration::from_secs(8);
    while pool.thread_count() > 1 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(pool.thread_count(), 1);
    assert_eq!(run_batch(&pool, 4, 3).len(), 3);
}

#[test]
fn nested_tasks_prefer_the_local_queue() {
    let pool = Arc::new(ThreadPool::new(1, 1));
    let nested = pool.clone();
    let (tx, rx) = mpsc::channel();
    pool.execute(move || {
        let global = tx.clone();
        nested.execute_global(move || global.send("global").unwrap());
        nested.execute(move || tx.send("local").unwrap());
    });
    pool.wait();
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), ["local", "global"]);
}

#[test]
fn idle_workers_steal_nested_tasks() {
    let pool = Arc::new(ThreadPool::new(4, 4));
    let nested = Arc::clone(&pool);
    let (started, ids) = mpsc::channel();
    let (release, resume) = mpsc::channel::<()>();
    pool.execute(move || {
        started.send(thread::current().id()).unwrap();
        let mut releases = Vec::new();
        for _ in 0..3 {
            let started = started.clone();
            let (release, resume) = mpsc::channel::<()>();
            releases.push(release);
            nested.execute(move || {
                started.send(thread::current().id()).unwrap();
                let _ = resume.recv();
            });
        }
        let _ = resume.recv();
    });

    let workers: HashSet<_> = (0..4)
        .map(|_| ids.recv_timeout(Duration::from_secs(1)).unwrap())
        .collect();
    drop(release);
    pool.wait();
    assert_eq!(workers.len(), 4);
}

#[test]
fn global_work_runs_before_local_backlog_drains() {
    let pool = Arc::new(ThreadPool::new(1, 1));
    let nested = Arc::clone(&pool);
    let (tx, rx) = mpsc::channel();
    pool.execute(move || {
        let global = tx.clone();
        nested.execute_global(move || global.send("global").unwrap());
        for _ in 0..100 {
            let local = tx.clone();
            nested.execute(move || local.send("local").unwrap());
        }
    });
    pool.wait();
    let order: Vec<_> = rx.try_iter().collect();
    assert_eq!(order.len(), 101);
    assert_eq!(order.iter().position(|&task| task == "global"), Some(32));
}

#[test]
fn scales_before_slow_tasks_are_considered_blocked() {
    let pool = ThreadPool::new(1, 2);
    for _ in 0..50 {
        pool.execute(|| thread::sleep(Duration::from_millis(20)));
    }
    pool.wait();
    assert_eq!(pool.peak_thread_count(), 2);
}

#[test]
fn compensates_when_all_workers_are_blocked() {
    check_compensation(16, 16);
}

#[test]
fn compensates_when_the_replacement_also_blocks() {
    check_compensation(1, 2);
}

fn check_compensation(threads: usize, blockers: usize) {
    let pool = ThreadPool::new(threads, threads);
    let (tx, rx) = mpsc::channel();
    let mut releases = Vec::new();
    for _ in 0..blockers {
        let (release, resume) = mpsc::channel();
        releases.push(release);
        let tx = tx.clone();
        pool.execute(move || {
            let released = resume.recv_timeout(Duration::from_secs(5)).is_ok();
            tx.send(released).unwrap();
        });
    }
    pool.execute(move || {
        for release in releases {
            let _ = release.send(());
        }
    });
    pool.wait();
    assert_eq!(rx.try_iter().filter(|ok| *ok).count(), blockers);
    assert_eq!(pool.peak_thread_count(), blockers + 1);
}

#[test]
fn compensation_stops_at_two_extra_workers() {
    let pool = ThreadPool::new(1, 1);
    let (started, events) = mpsc::channel();
    let mut releases = Vec::new();
    for _ in 0..3 {
        let (release, resume) = mpsc::channel::<()>();
        releases.push(release);
        let started = started.clone();
        pool.execute(move || {
            started.send(()).unwrap();
            let _ = resume.recv();
        });
    }
    pool.execute(move || started.send(()).unwrap());
    for _ in 0..3 {
        events.recv_timeout(Duration::from_secs(3)).unwrap();
    }
    let fourth = events.recv_timeout(Duration::from_secs(2));
    drop(releases);
    pool.wait();
    assert_eq!(fourth, Err(mpsc::RecvTimeoutError::Timeout));
    assert_eq!(pool.peak_thread_count(), 3);
    events.try_recv().unwrap();
}

#[test]
fn rescues_local_work_from_a_blocked_worker() {
    let pool = Arc::new(ThreadPool::new(1, 1));
    let nested = pool.clone();
    let (tx, rx) = mpsc::channel();
    pool.execute(move || {
        let (release, resume) = mpsc::channel();
        nested.execute(move || {
            let _ = release.send(());
        });
        tx.send(resume.recv_timeout(Duration::from_secs(5)).is_ok())
            .unwrap();
    });
    pool.wait();
    assert!(rx.try_recv().unwrap());
}
