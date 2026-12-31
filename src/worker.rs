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

fn catch<F>(func: F) -> io::Result<()>
where
    F: FnOnce() -> io::Result<()>,
{
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(func))
        .unwrap_or_else(|payload| Err(panic_error(&*payload)))
}

type Failure = (io::ErrorKind, String);

fn failure_of(error: &io::Error) -> Failure {
    (error.kind(), error.to_string())
}

fn error_of(failure: &Failure) -> io::Error {
    io::Error::new(failure.0, failure.1.clone())
}

enum Message<T> {
    Item(T),
    Flush(Sender<io::Result<()>>),
}

pub(crate) struct Worker<T: Send + 'static> {
    sender: Option<Sender<Message<T>>>,
    thread: Option<JoinHandle<io::Result<()>>>,
    failure: Option<Failure>,
}

impl<T: Send + 'static> Worker<T> {
    /// `flush` runs at each barrier and once more as finalization on
    /// shutdown, even after a failure; the first failure wins.
    pub fn with_state<S, F, C>(mut state: S, mut process: F, mut flush: C) -> Self
    where
        S: Send + 'static,
        F: FnMut(&mut S, T) -> io::Result<()> + Send + 'static,
        C: FnMut(&mut S) -> io::Result<()> + Send + 'static,
    {
        let (sender, receiver) = channel::<Message<T>>();
        let thread = spawn(move || {
            // Catch panics per message so finalization always runs; a
            // panicking process must not leave e.g. the mmap log grown
            // with trailing zeros. A failure stops processing: queued
            // items after it are dropped, never written past a gap.
            let mut failure: Option<Failure> = None;
            while let Ok(message) = receiver.recv() {
                let result = match message {
                    Message::Item(item) => catch(|| process(&mut state, item)),
                    Message::Flush(reply) => {
                        let result = catch(|| flush(&mut state));
                        let _ = reply.send(match &result {
                            Ok(()) => Ok(()),
                            Err(error) => Err(error_of(&failure_of(error))),
                        });
                        result
                    }
                };
                if let Err(error) = result {
                    failure = Some(failure_of(&error));
                    break;
                }
            }
            let completion = catch(|| flush(&mut state));
            match failure {
                Some(failure) => Err(error_of(&failure)),
                None => completion,
            }
        });
        Self {
            sender: Some(sender),
            thread: Some(thread),
            failure: None,
        }
    }

    pub fn send(&mut self, item: T) -> io::Result<()> {
        if let Some(failure) = &self.failure {
            return Err(error_of(failure));
        }
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "observer is closed"))?;
        if sender.send(Message::Item(item)).is_err() {
            self.shutdown()?;
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "observer worker stopped",
            ));
        }
        Ok(())
    }

    /// Barrier: every item queued before this call is processed and the
    /// flush hook has run before it returns. The worker stays usable
    /// after success; after a failure it is fail-stop and later calls
    /// report the first error. Flushing a shut-down worker reports the
    /// shutdown outcome, since its queue is already drained.
    pub fn flush(&mut self) -> io::Result<()> {
        if let Some(failure) = &self.failure {
            return Err(error_of(failure));
        }
        let Some(sender) = &self.sender else {
            return Ok(());
        };
        let (reply_sender, reply_receiver) = channel();
        if sender.send(Message::Flush(reply_sender)).is_err() {
            self.shutdown()?;
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "observer worker stopped",
            ));
        }
        match reply_receiver.recv() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                self.failure = Some(failure_of(&error));
                Err(error)
            }
            Err(_) => {
                self.shutdown()?;
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "observer worker stopped",
                ))
            }
        }
    }

    pub fn shutdown(&mut self) -> io::Result<()> {
        self.sender.take();
        if let Some(thread) = self.thread.take() {
            let result = thread
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("observer worker panicked")));
            if let Err(error) = result {
                self.failure.get_or_insert_with(|| failure_of(&error));
            }
        }
        match &self.failure {
            Some(failure) => Err(error_of(failure)),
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
        Arc, Mutex,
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

    #[test]
    fn flush_drains_queued_items_and_worker_stays_usable() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let processed = Arc::clone(&log);
        let flushed = Arc::clone(&log);
        let mut worker = Worker::with_state(
            (),
            move |_, item: u64| {
                processed.lock().unwrap().push(item);
                Ok(())
            },
            move |_| {
                flushed.lock().unwrap().push(0);
                Ok(())
            },
        );
        worker.send(1).unwrap();
        worker.send(2).unwrap();
        worker.flush().unwrap();
        // The barrier returned only after both items and the flush hook.
        assert_eq!(*log.lock().unwrap(), vec![1, 2, 0]);
        worker.send(3).unwrap();
        worker.flush().unwrap();
        assert_eq!(*log.lock().unwrap(), vec![1, 2, 0, 3, 0]);
        worker.shutdown().unwrap();
        worker.flush().unwrap();
        assert!(worker.send(4).is_err());
    }

    #[test]
    fn flush_surfaces_write_failure_mid_session() {
        let mut worker = Worker::with_state(
            (),
            |_, _: ()| Err(io::Error::other("write failed")),
            |_| Ok(()),
        );
        worker.send(()).unwrap();
        assert_eq!(worker.flush().unwrap_err().to_string(), "write failed");
        // Fail-stop: the first error wins for every later call.
        assert_eq!(worker.flush().unwrap_err().to_string(), "write failed");
        assert_eq!(worker.send(()).unwrap_err().to_string(), "write failed");
        assert_eq!(worker.shutdown().unwrap_err().to_string(), "write failed");
    }

    #[test]
    fn flush_hook_failure_is_fail_stop_but_still_finalizes() {
        let flushes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&flushes);
        let mut worker = Worker::<()>::with_state(
            (),
            |_, _| Ok(()),
            move |_| {
                // Barrier flush fails; the finalization retry succeeds
                // but must not mask the first error.
                if count.fetch_add(1, Ordering::Relaxed) == 0 {
                    Err(io::Error::other("flush failed"))
                } else {
                    Ok(())
                }
            },
        );
        worker.send(()).unwrap();
        assert_eq!(worker.flush().unwrap_err().to_string(), "flush failed");
        assert_eq!(worker.send(()).unwrap_err().to_string(), "flush failed");
        assert_eq!(worker.shutdown().unwrap_err().to_string(), "flush failed");
        assert_eq!(flushes.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn flush_panic_surfaces_instead_of_hanging() {
        let flushes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&flushes);
        let mut worker = Worker::<()>::with_state(
            (),
            |_, _| Ok(()),
            move |_| {
                if count.fetch_add(1, Ordering::Relaxed) == 0 {
                    panic!("flush on fire");
                }
                Ok(())
            },
        );
        let error = worker.flush().unwrap_err();
        assert!(error.to_string().contains("flush on fire"), "{error}");
        assert_eq!(
            worker.shutdown().unwrap_err().to_string(),
            error.to_string()
        );
        assert_eq!(flushes.load(Ordering::Relaxed), 2);
    }
}
