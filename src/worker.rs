use std::io;
use std::sync::mpsc::{Sender, channel};
use std::thread::{JoinHandle, spawn};

fn panic_error(payload: &(dyn std::any::Any + Send)) -> io::Error {
    let message = payload
        .downcast_ref::<&'static str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string());
    io::Error::other(format!("observer worker panicked: {message}"))
}

pub(crate) struct Worker<T: Send + 'static> {
    sender: Option<Sender<T>>,
    thread: Option<JoinHandle<io::Result<()>>>,
    failure: Option<(io::ErrorKind, String)>,
}

impl<T: Send + 'static> Worker<T> {
    pub fn new<F>(mut func: F) -> Self
    where
        F: FnMut(T) -> io::Result<()> + Send + 'static,
    {
        Self::with_state((), move |_, item| func(item), |_| Ok(()))
    }

    pub fn with_state<S, F, C>(mut state: S, mut process: F, complete: C) -> Self
    where
        S: Send + 'static,
        F: FnMut(&mut S, T) -> io::Result<()> + Send + 'static,
        C: FnOnce(&mut S) -> io::Result<()> + Send + 'static,
    {
        let (sender, receiver) = channel::<T>();
        let thread = spawn(move || {
            // catch panics so finalization always runs; a panicking
            // process must not leave e.g. the mmap log grown with
            // trailing zeros
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                receiver
                    .iter()
                    .try_for_each(|item| process(&mut state, item))
            }))
            .unwrap_or_else(|payload| Err(panic_error(&*payload)));
            // Always attempt finalization, preserving the first failure.
            let completion =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    complete(&mut state)
                }))
                .unwrap_or_else(|payload| Err(panic_error(&*payload)));
            result.and(completion)
        });
        Self {
            sender: Some(sender),
            thread: Some(thread),
            failure: None,
        }
    }

    pub fn send(&mut self, item: T) -> io::Result<()> {
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "observer is closed"))?;
        if sender.send(item).is_err() {
            self.shutdown()?;
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "observer worker stopped",
            ));
        }
        Ok(())
    }

    pub fn shutdown(&mut self) -> io::Result<()> {
        self.sender.take();
        if let Some(thread) = self.thread.take() {
            let result = thread
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("observer worker panicked")));
            if let Err(error) = result {
                self.failure = Some((error.kind(), error.to_string()));
            }
        }
        match &self.failure {
            Some((kind, message)) => Err(io::Error::new(*kind, message.clone())),
            None => Ok(()),
        }
    }
}

impl<T: Send + 'static> Drop for Worker<T> {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    #[test]
    fn reports_write_failure_and_still_finalizes() {
        let finalized = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&finalized);
        let mut worker = Worker::with_state(
            (),
            |_, _: ()| Err(io::Error::other("write failed")),
            move |_| {
                flag.store(true, Ordering::Relaxed);
                Ok(())
            },
        );
        worker.send(()).unwrap();
        assert_eq!(worker.shutdown().unwrap_err().to_string(), "write failed");
        assert!(finalized.load(Ordering::Relaxed));
        assert_eq!(worker.shutdown().unwrap_err().to_string(), "write failed");
        assert!(worker.send(()).is_err());
    }

    #[test]
    fn panic_still_finalizes_and_reports_message() {
        let finalized = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&finalized);
        let mut worker = Worker::with_state(
            (),
            |_, _: ()| panic!("disk on fire"),
            move |_| {
                flag.store(true, Ordering::Relaxed);
                Ok(())
            },
        );
        worker.send(()).unwrap();
        let error = worker.shutdown().unwrap_err();
        assert!(error.to_string().contains("disk on fire"), "{error}");
        assert!(finalized.load(Ordering::Relaxed));
    }

    #[test]
    fn reports_flush_failure() {
        let mut worker =
            Worker::<()>::with_state((), |_, _| Ok(()), |_| Err(io::Error::other("flush failed")));
        assert_eq!(worker.shutdown().unwrap_err().to_string(), "flush failed");
    }
}
