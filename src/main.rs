use std::{
    marker::PhantomData,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
        Arc, Mutex,
    },
    thread::{spawn, JoinHandle},
    time::Duration,
};
use thiserror::Error;
struct Pending;
struct Running;
struct Completed;
struct Failed;

static TASK_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Error, Debug)]
pub enum SchedulerError {
    #[error("scheduler is shut down")]
    ShutDown,

    #[error("task {0:?} failed: {1}")]
    TaskFailed(TaskId, String),

    #[error("channel send error")]
    ChannelError(#[from] std::sync::mpsc::SendError<()>),

    #[error("worker panicked")]
    WorkerPanic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskId(u64);

struct Task<State, R> {
    id: TaskId,
    name: String,
    _state: PhantomData<State>,
    _result: PhantomData<R>,
}

impl<R> Task<Pending, R> {
    fn start(self) -> Task<Running, R> {
        Task::<Running, R> {
            id: self.id,
            name: self.name,
            _state: PhantomData,
            _result: PhantomData,
        }
    }
}

impl<R> Task<Running, R> {
    fn mark_completed(self) -> Task<Completed, R> {
        Task::<Completed, R> {
            id: self.id,
            name: self.name,
            _state: PhantomData,
            _result: PhantomData,
        }
    }

    fn mark_failed(self) -> Task<Failed, R> {
        Task::<Failed, R> {
            id: self.id,
            name: self.name,
            _state: PhantomData,
            _result: PhantomData,
        }
    }
}

struct WorkItem<R: Send + 'static> {
    id: TaskId,
    name: String,
    work: Box<dyn FnOnce() -> Result<R, String> + Send>,
}

impl<R: Send + 'static> WorkItem<R> {
    pub fn new(name: String, work: Box<dyn FnOnce() -> Result<R, String> + Send>) -> Self {
        Self {
            id: TaskId(TASK_ID_COUNTER.fetch_add(1, Ordering::SeqCst)),
            name,
            work,
        }
    }
}

struct Scheduler<R: Send + 'static> {
    sender: Option<mpsc::Sender<WorkItem<R>>>,
    results: mpsc::Receiver<TaskResult<R>>,
    workers: Vec<JoinHandle<()>>,
}

struct TaskResult<R> {
    id: TaskId,
    name: String,
    outcome: Result<R, String>,
}

impl<R: Send + 'static> Scheduler<R> {
    pub fn new(num_workers: usize) -> Self {
        let (submit_tx, submit_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();

        let submit_rx = Arc::new(Mutex::new(submit_rx));

        let workers: Vec<_> = (0..num_workers)
            .map(|_| {
                let submit_rx = Arc::clone(&submit_rx);
                let result_tx = result_tx.clone();
                spawn(move || Self::worker(submit_rx, result_tx))
            })
            .collect();

        Self {
            sender: Some(submit_tx),
            results: result_rx,
            workers,
        }
    }

    pub fn submit(&self, item: WorkItem<R>) -> Result<TaskId, SchedulerError> {
        let id = item.id;
        match self.sender.as_ref() {
            Some(sender) => match sender.send(item) {
                Ok(_) => Ok(id),
                Err(_) => Err(SchedulerError::ShutDown),
            },
            None => Err(SchedulerError::ShutDown),
        }
    }

    pub fn shutdown(self) -> Vec<TaskResult<R>> {
        drop(self.sender);

        // Wait for all workers to finish
        for worker in self.workers {
            let _ = worker.join();
        }

        // Collect all remaining results
        let mut results = Vec::new();
        while let Ok(r) = self.results.recv() {
            results.push(r);
        }

        results
    }

    fn worker(
        task_receiver: Arc<Mutex<Receiver<WorkItem<R>>>>,
        result_sender: Sender<TaskResult<R>>,
    ) {
        loop {
            let work_item = {
                let rx = task_receiver.lock().unwrap();
                rx.recv_timeout(Duration::from_millis(100))
            };

            match work_item {
                Ok(work_item) => {
                    let result = (work_item.work)();

                    let _ = result_sender.send(TaskResult {
                        id: work_item.id,
                        name: work_item.name,
                        outcome: result,
                    });
                }
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}

fn main() {
    println!("=== Task Scheduler Test ===\n");

    // Create a scheduler with 3 worker threads
    let scheduler: Scheduler<i32> = Scheduler::new(3);
    println!("Created scheduler with 3 workers\n");

    // Submit 5 tasks with different behaviors
    let tasks = vec![
        (
            "task_fast_success",
            Box::new(|| Ok(42)) as Box<dyn FnOnce() -> Result<i32, String> + Send>,
        ),
        (
            "task_slow_success",
            Box::new(|| {
                std::thread::sleep(std::time::Duration::from_millis(500));
                Ok(100)
            }),
        ),
        ("task_another_fast", Box::new(|| Ok(200))),
        (
            "task_will_fail",
            Box::new(|| Err("Intentional failure".to_string())),
        ),
        (
            "task_final",
            Box::new(|| {
                std::thread::sleep(std::time::Duration::from_millis(300));
                Ok(999)
            }),
        ),
    ];

    println!("Submitting {} tasks...", tasks.len());
    let start_time = std::time::Instant::now();

    let mut task_ids = Vec::new();
    for (name, work) in tasks {
        let item = WorkItem::new(name.to_string(), work);
        match scheduler.submit(item) {
            Ok(returned_id) => {
                println!("  Submitted '{}' with ID {:?}", name, returned_id);
                task_ids.push(returned_id);
            }
            Err(e) => {
                println!("  Failed to submit '{}': {}", name, e);
            }
        }
    }

    println!("\nAll tasks submitted. Shutting down and waiting for completion...\n");

    // Shutdown and collect results
    let results = scheduler.shutdown();
    let elapsed = start_time.elapsed();

    println!("\n=== Results ===");
    println!("Total time: {:.2?}", elapsed);
    println!("Tasks completed: {}\n", results.len());

    // Analyze results
    let mut succeeded = 0;
    let mut failed = 0;

    for result in &results {
        match &result.outcome {
            Ok(val) => {
                println!("  ✓ '{}' (ID: {:?}) = {}", result.name, result.id, val);
                succeeded += 1;
            }
            Err(e) => {
                println!("  ✗ '{}' (ID: {:?}) failed: {}", result.name, result.id, e);
                failed += 1;
            }
        }
    }

    println!("\n=== Summary ===");
    println!("  Submitted: {}", task_ids.len());
    println!("  Succeeded: {}", succeeded);
    println!("  Failed: {}", failed);
    println!("  Total returned: {}", results.len());

    // Verify all submitted tasks were returned
    if results.len() == task_ids.len() {
        println!("\n✅ All tasks completed and returned!");
    } else {
        println!(
            "\n⚠️  Mismatch: submitted {} but got {} results",
            task_ids.len(),
            results.len()
        );
    }

    // Check that tasks ran concurrently (total time should be less than sequential)
    // Sequential would be ~800ms, concurrent should be ~500ms (limited by slowest task)
    if elapsed.as_millis() < 700 {
        println!("✅ Tasks appear to have run concurrently (time < 700ms)");
    } else {
        println!("⚠️  Tasks may not have run concurrently (time >= 700ms)");
    }
}
