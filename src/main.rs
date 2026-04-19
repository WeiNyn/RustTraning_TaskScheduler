use std::{
    arch::aarch64::vdups_lane_u32,
    marker::PhantomData,
    sync::{
        Arc, Mutex,
        mpsc::{self, Receiver, RecvError, RecvTimeoutError, Sender},
    },
    thread::{JoinHandle, sleep, sleep_ms, spawn},
    time::Duration,
};
use thiserror::Error;
struct Pending;
struct Running;
struct Completed;
struct Failed;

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
            id: TaskId(0),
            name: name,
            work: work,
        }
    }
}

struct Scheduler<R: Send + 'static> {
    sender: Option<mpsc::Sender<WorkItem<R>>>,
    results: mpsc::Receiver<TaskResult<R>>,
    num_workers: usize,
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

        let move_submit_rx = Arc::new(Mutex::new(submit_rx));

        let _ = (0..num_workers)
            .map(|_| {
                let move_submit_rx = move_submit_rx.clone();
                let result_tx = result_tx.clone();
                spawn(move || Self::worker(move_submit_rx.clone(), result_tx.clone()))
            })
            .collect::<Vec<_>>();

        Self {
            sender: Some(submit_tx),
            results: result_rx,
            num_workers: num_workers,
        }
    }

    pub fn submit(&self, item: WorkItem<R>) -> Result<TaskId, SchedulerError> {
        let sender = self.sender.clone().unwrap();
        let id = item.id;
        match sender.send(item) {
            Ok(_) => Ok(id),
            Err(_) => Err(SchedulerError::ShutDown),
        }
    }

    pub fn shutdown(self) -> Vec<TaskResult<R>> {
        drop(self.sender);

        let mut results = Vec::new();
        loop {
            match self.results.try_recv() {
                Ok(r) => results.push(r),
                Err(e) => match e {
                    mpsc::TryRecvError::Empty => sleep(Duration::from_millis(500)),
                    mpsc::TryRecvError::Disconnected => {
                        break;
                    }
                },
            }
        }

        results
    }

    fn worker(
        task_receiver: Arc<Mutex<Receiver<WorkItem<R>>>>,
        result_sender: Sender<TaskResult<R>>,
    ) {
        loop {
            let task_receiver = task_receiver.lock().unwrap();
            match task_receiver.recv_timeout(Duration::from_millis(500)) {
                Ok(work_item) => {
                    let result = (work_item.work)();

                    let _ = result_sender.send(TaskResult {
                        id: work_item.id,
                        name: work_item.name,
                        outcome: result,
                    });
                }
                Err(e) => match e {
                    RecvTimeoutError::Timeout => {
                        sleep(Duration::from_millis(500));
                    }
                    RecvTimeoutError::Disconnected => {
                        break;
                    }
                },
            }
        }
    }
}

fn main() {
    println!("Hello, world!");
}
