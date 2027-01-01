use crate::kernel::{AioContext, AlignedBuf};
use ozzy_io::Class;
use ozzy_io_pool::direct::{OwnedFile, Queue, Worker, Write};
use rustix::event::{EventfdFlags, PollFd, PollFlags, eventfd, poll};
use std::{
    io,
    os::fd::OwnedFd,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Wake, Waker},
};

/// Runs direct writes through one kernel context: at most `depth` data writes,
/// and one progress write beside them.
pub(crate) struct Driver {
    pub(crate) depth: usize,
}

/// Wakers run on submitting threads and cannot fail. A failed eventfd write
/// is recorded here; the worker observes it on its next turn and stops.
#[derive(Debug)]
struct Signal {
    fd: OwnedFd,
    failed: AtomicBool,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        loop {
            match rustix::io::write(&self.fd, &1_u64.to_ne_bytes()) {
                Err(rustix::io::Errno::INTR) => {}
                // EAGAIN means the counter is already readable. The descriptor
                // remains owned through this call and cannot be concurrently closed.
                Ok(_) | Err(rustix::io::Errno::AGAIN) => return,
                Err(_) => {
                    self.failed.store(true, Ordering::Release);
                    return;
                }
            }
        }
    }
}

impl Signal {
    fn clear(&self) -> io::Result<()> {
        loop {
            match rustix::io::read(&self.fd, &mut [0_u8; 8]) {
                Err(rustix::io::Errno::INTR) => {}
                Ok(_) | Err(rustix::io::Errno::AGAIN) => return Ok(()),
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl Worker for Driver {
    fn run(self: Box<Self>, queue: &mut Queue) -> io::Result<()> {
        let signal = Arc::new(Signal {
            fd: eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?,
            failed: AtomicBool::new(false),
        });
        let waker = Waker::from(signal.clone());
        let mut kernel = Submissions {
            context: AioContext::new(self.depth + 1)?,
            data: 0,
            progress: 0,
            held: None,
        };
        loop {
            // Clear first, then register and inspect. A wake before register
            // is covered by the subsequent state inspection. Never clear a
            // wake after registration: it may have consumed that registration.
            signal.clear()?;
            if signal.failed.load(Ordering::Acquire) {
                return Err(io::Error::other("AIO worker wake failed"));
            }
            queue.register(&waker);
            kernel.reap()?;
            kernel.submit_queued(queue, self.depth);
            if kernel.held.is_none() && queue.drained() {
                return Ok(());
            }
            wait(&signal, &kernel.context)?;
        }
    }
}

/// The kernel context and this worker's writes in it: the count in flight per
/// class, and at most one write the kernel refused for lack of resources.
struct Submissions {
    context: AioContext<Write, OwnedFile>,
    data: usize,
    progress: usize,
    held: Option<(Write, AlignedBuf)>,
}

impl Submissions {
    const fn in_flight(&mut self, class: Class) -> &mut usize {
        match class {
            Class::Data => &mut self.data,
            Class::Progress => &mut self.progress,
        }
    }

    /// Finish every completed write.
    fn reap(&mut self) -> io::Result<()> {
        let (data, progress) = (&mut self.data, &mut self.progress);
        self.context.reap(|write, buffer, result| {
            match write.class() {
                Class::Data => *data -= 1,
                Class::Progress => *progress -= 1,
            }
            // No uncharged staging cache: release scratch before the reply.
            drop(buffer);
            write.finish(result);
        })?;
        Ok(())
    }

    /// Submit the held write first, once a completion has returned kernel
    /// resources, then queued writes up to each class's limit.
    fn submit_queued(&mut self, queue: &mut Queue, depth: usize) {
        if let Some((write, buffer)) = self.held.take() {
            self.submit(write, buffer);
        }
        for (class, limit) in [(Class::Progress, 1), (Class::Data, depth)] {
            while self.held.is_none() && *self.in_flight(class) < limit {
                let Some(write) = queue.try_recv(class) else {
                    break;
                };
                let mut buffer = AlignedBuf::default();
                if let Err(error) = buffer.fill(
                    write.data().len(),
                    write.data().parts().iter().map(AsRef::as_ref),
                ) {
                    drop(buffer);
                    write.finish(Err(error));
                    continue;
                }
                self.submit(write, buffer);
            }
        }
    }

    /// Submit `write`, or finish it with the refusal. A refusal for lack of
    /// kernel resources while other writes are in flight holds it instead,
    /// until their next completion.
    fn submit(&mut self, write: Write, buffer: AlignedBuf) {
        let class = write.class();
        match self
            .context
            .submit_write(write.file(), write.offset(), buffer, write)
        {
            Ok(()) => *self.in_flight(class) += 1,
            Err((write, buffer, error))
                if error.kind() == io::ErrorKind::WouldBlock && self.context.in_flight() > 0 =>
            {
                self.held = Some((write, buffer));
            }
            Err((write, buffer, error)) => {
                drop(buffer);
                write.finish(Err(error));
            }
        }
    }
}

/// Block until a wake or a kernel completion is ready.
fn wait(signal: &Signal, context: &AioContext<Write, OwnedFile>) -> io::Result<()> {
    let mut descriptors = [
        PollFd::new(&signal.fd, PollFlags::IN),
        PollFd::new(context, PollFlags::IN),
    ];
    loop {
        match poll(&mut descriptors, None) {
            Err(rustix::io::Errno::INTR) => {}
            Ok(_) => break,
            Err(error) => return Err(error.into()),
        }
    }
    if descriptors.iter().any(|fd| {
        fd.revents()
            .intersects(PollFlags::ERR | PollFlags::HUP | PollFlags::NVAL)
    }) {
        return Err(io::Error::other("AIO worker readiness failed"));
    }
    Ok(())
}
