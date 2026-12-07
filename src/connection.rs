use bytes::{Buf, BufMut, BytesMut};
use fallible_iterator::FallibleIterator;
use may::coroutine::JoinHandle;
use may::go;
use may::io::{WaitIo, WaitIoWaker};
use may::net::TcpStream;
use may::queue::mpsc::Queue;
use may::sync::mpsc;
use may::sync::spsc;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use spin::Mutex;

use crate::codec::{BackendMessage, BackendMessages, FrontendMessage};
use crate::copy_in::CopyInReceiver;
use crate::{Error, Notification};

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const IO_BUF_SIZE: usize = 4096 * 2;

pub enum RequestMessages {
    Single(FrontendMessage),
    CopyIn(CopyInReceiver),
}

/// Owned, shareable handle to one client handle's response channel.
///
/// The response channel is single-producer (only the connection loop pushes)
/// and single-consumer (only the client handle reads), which is exactly what
/// `spsc` is for. Its `Sender` is neither cloneable nor `Sync` - `push` is
/// unsynchronised - so it reaches the io coroutine behind an `Arc<Mutex>`.
/// The lock is uncontended by construction: `decode_messages` is its only
/// lock site, and every request carrying this handle belongs to one
/// connection, whose loop is the only sender. Hence the spin lock.
///
/// Shared ownership, not a transmuted borrow: requests can sit in the queues
/// after the originating Client is dropped, so a borrow here would dangle
/// into freed Client memory the moment drop stopped being an instant kill.
pub(crate) type ResponseSender = Arc<Mutex<spsc::Sender<BackendMessages>>>;

pub struct Request {
    tag: usize,
    messages: RequestMessages,
    sender: ResponseSender,
}

impl Request {
    #[inline]
    pub fn new(tag: usize, messages: RequestMessages, sender: ResponseSender) -> Request {
        Request {
            tag,
            messages,
            sender,
        }
    }
}

pub struct Response {
    tag: usize,
    tx: ResponseSender,
}

/// Asynchronous notifications delivered by the server: a queue the connection
/// coroutine fills and the client drains, plus a signal a consumer can park on
/// instead of polling the queue.
///
/// The signal is a channel holding at most one unit, not a `Semphore`:
/// `Semphore::wait_timeout` leaves the timed-out waiter's blocker in the
/// semaphore's queue until a later `post`, so a consumer waiting in short
/// slices between rare notifications grows that queue without bound (about
/// 3 KB/s at 50 ms slices). A channel keeps one waiter slot and clears it on
/// timeout.
pub(crate) struct Notifications {
    queue: Queue<Notification>,
    /// Set while a unit is in the channel; at most one is ever queued, so a
    /// consumer that only drains `queue` costs nothing per notification.
    signalled: AtomicBool,
    ready_tx: std::sync::Mutex<mpsc::Sender<()>>,
    ready_rx: may::sync::Mutex<mpsc::Receiver<()>>,
    /// Set when the connection coroutine exits.
    closed: AtomicBool,
}

impl Notifications {
    fn new() -> Self {
        let (tx, rx) = mpsc::channel();
        Notifications {
            queue: Queue::new(),
            signalled: AtomicBool::new(false),
            ready_tx: std::sync::Mutex::new(tx),
            ready_rx: may::sync::Mutex::new(rx),
            closed: AtomicBool::new(false),
        }
    }

    fn push(&self, notification: Notification) {
        self.queue.push(notification);
        self.wake();
    }

    /// The connection closed: no more notifications; wake a consumer.
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.wake();
    }

    /// Wake a consumer parked in `wait`, if there is no wake-up pending already.
    pub(crate) fn wake(&self) {
        if !self.signalled.swap(true, Ordering::AcqRel) {
            let tx = self.ready_tx.lock().unwrap_or_else(|p| p.into_inner());
            let _ = tx.send(());
        }
    }

    /// Park until woken or `timeout` passes; `false` on timeout. One consumer
    /// waits at a time; the others queue on the receiver's lock.
    pub(crate) fn wait(&self, timeout: std::time::Duration) -> bool {
        let rx = self.ready_rx.lock().unwrap_or_else(|p| p.into_inner());
        match rx.recv_timeout(timeout) {
            Ok(()) => {
                // Cleared after taking the unit: a push from here on wakes
                // again, and the caller re-checks the queue after this returns.
                self.signalled.store(false, Ordering::Release);
                true
            }
            Err(_) => false,
        }
    }

    pub(crate) fn queue(&self) -> &Queue<Notification> {
        &self.queue
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// A connection to a PostgreSQL database.
pub(crate) struct Connection {
    /// Held only to keep the io coroutine owned; dropping it DETACHES. The
    /// coroutine is never cancelled (cancel skips destructors, leaking the
    /// socket) and never joined (drop can run inside a coroutine that is
    /// itself being cancelled, where parking to join aborts the process).
    _io_handle: JoinHandle<()>,
    req_queue: Arc<Queue<Request>>,
    /// Asynchronous notifications delivered by the server, filled by the
    /// connection coroutine and drained by the client.
    notifications: Arc<Notifications>,
    waker: Arc<WaitIoWaker>,
    /// Cooperative shutdown: `drop` sets this and wakes the coroutine; the
    /// connection loop polls it and exits on its own stack, closing its own
    /// socket. Reaching in from outside (cancelling, or shutting the fd down
    /// from `drop`) corrupts the coroutine mid-flight.
    shutdown: Arc<AtomicBool>,
    id: usize,
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Signal the loop and wake it out of wait_io(); it exits on its own
        // stack, sends the protocol Terminate and closes its own socket. This
        // must NOT block: a Client can be dropped inside a coroutine that is
        // itself being cancelled, and parking there (to join) aborts. The
        // waker holds an Arc to the reactor slot, so waking after the loop
        // has already exited is a harmless no-op.
        self.shutdown.store(true, Ordering::Release);
        self.waker.wakeup();
    }
}

#[inline]
pub(crate) fn reserve_buf(buf: &mut BytesMut) {
    let rem = buf.capacity() - buf.len();
    if rem < 512 {
        buf.reserve(IO_BUF_SIZE - rem);
    }
}

#[inline]
#[cold]
fn err<T>(e: io::Error) -> io::Result<T> {
    Err(e)
}

#[inline]
fn nonblock_write(stream: &mut impl Write, write_buf: &mut BytesMut) -> io::Result<usize> {
    let buf = write_buf.chunk();
    let len = buf.len();
    let mut write_cnt = 0;
    while write_cnt < len {
        match stream.write(unsafe { buf.get_unchecked(write_cnt..) }) {
            Ok(0) => return err(io::Error::new(io::ErrorKind::BrokenPipe, "closed")),
            Ok(n) => write_cnt += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) => return err(e),
        }
    }
    write_buf.advance(write_cnt);
    Ok(write_cnt)
}

#[inline]
fn nonblock_read(stream: &mut impl Read, read_buf: &mut BytesMut) -> io::Result<bool> {
    reserve_buf(read_buf);
    let buf: &mut [u8] = unsafe { std::mem::transmute(read_buf.chunk_mut()) };
    let len = buf.len();
    let mut read_cnt = 0;
    while read_cnt < len {
        match stream.read(unsafe { buf.get_unchecked_mut(read_cnt..) }) {
            Ok(0) => return err(io::Error::new(io::ErrorKind::BrokenPipe, "closed")),
            Ok(n) => read_cnt += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) => return err(e),
        }
    }
    unsafe { read_buf.advance_mut(read_cnt) };
    Ok(read_cnt < len)
}

#[inline]
fn decode_messages(
    read_buf: &mut BytesMut,
    rsp_queue: &mut VecDeque<Response>,
    parameters: &mut HashMap<String, String>,
    notifications: &Notifications,
) -> Result<(), Error> {
    use crate::codec::PostgresCodec;

    // parse the messages
    while let Some(msg) = PostgresCodec.decode(read_buf).map_err(Error::io)? {
        match msg {
            BackendMessage::Normal {
                mut messages,
                request_complete,
            } => {
                let response = match rsp_queue.front() {
                    Some(response) => response,
                    None => match messages.next().map_err(Error::parse)? {
                        Some((_, Message::ErrorResponse(error))) => return Err(Error::db(error)),
                        _ => return Err(Error::unexpected_message()),
                    },
                };

                messages.tag = response.tag;
                // Uncontended by construction: this loop is the only writer
                // of any response channel (see ResponseSender).
                response.tx.lock().send(messages).ok();

                if request_complete {
                    rsp_queue.pop_front();
                }
            }
            BackendMessage::Async(Message::NoticeResponse(_body)) => {}
            BackendMessage::Async(Message::NotificationResponse(body)) => {
                notifications.push(Notification {
                    process_id: body.process_id(),
                    channel: body.channel().map_err(Error::parse)?.to_string(),
                    payload: body.message().map_err(Error::parse)?.to_string(),
                });
            }
            BackendMessage::Async(Message::ParameterStatus(body)) => {
                parameters.insert(
                    body.name().map_err(Error::parse)?.to_string(),
                    body.value().map_err(Error::parse)?.to_string(),
                );
            }
            BackendMessage::Async(_) => unreachable!(),
        }
    }
    Ok(())
}

/// Move whatever copy-in data is currently available into the write buffer.
///
/// Returns without waiting when the channel is empty, leaving the receiver in
/// `pending` so the caller retries on the next pass. Clearing `pending` signals
/// the copy is over — either finished (`Done`, which the receiver turns into
/// `CopyDone`/`Sync`) or abandoned, when the sender was dropped and the receiver
/// produces `CopyFail`/`Sync`.
#[inline]
fn drain_copy_in(pending: &mut Option<CopyInReceiver>, write_buf: &mut BytesMut) {
    let Some(rcv) = pending.as_mut() else {
        return;
    };

    loop {
        match rcv.try_recv() {
            Ok(Some(msg)) => {
                reserve_buf(write_buf);
                match msg {
                    FrontendMessage::Raw(buf) => write_buf.extend_from_slice(&buf),
                    FrontendMessage::CopyData(data) => data.write(write_buf),
                }
            }
            // Nothing queued yet; the client is still writing. Yield so the loop
            // can service reads, and pick this up again next pass.
            Ok(None) => return,
            // The copy has ended, in either direction.
            Err(()) => {
                *pending = None;
                return;
            }
        }
    }
}

#[inline]
fn process_req(
    req_queue: &Queue<Request>,
    rsp_queue: &mut VecDeque<Response>,
    write_buf: &mut BytesMut,
    pending_copy_in: &mut Option<CopyInReceiver>,
) -> io::Result<()> {
    // While a copy is in flight the connection is in COPY mode: the server will
    // only accept CopyData/CopyDone/CopyFail until it ends. Writing any other
    // queued request now would inject it into the copy stream and the server
    // would reject the whole thing with "unexpected message type during COPY".
    //
    // The previous blocking `rcv.recv()` gave this ordering for free, by never
    // leaving the copy arm. Draining without blocking means the guard has to be
    // explicit — requests simply wait their turn.
    if pending_copy_in.is_some() {
        return Ok(());
    }

    while let Some(req) = req_queue.pop() {
        reserve_buf(write_buf);
        rsp_queue.push_back(Response {
            tag: req.tag,
            tx: req.sender,
        });
        match req.messages {
            RequestMessages::Single(msg) => match msg {
                FrontendMessage::Raw(buf) => write_buf.extend_from_slice(&buf),
                FrontendMessage::CopyData(data) => data.write(write_buf),
            },
            RequestMessages::CopyIn(rcv) => {
                // Take ownership and drain without blocking. Blocking here — as
                // this used to, via `rcv.recv()` — parks the only coroutine that
                // reads the socket, while the client waits for a response that
                // only this coroutine can decode. That is a deadlock between the
                // two halves of one connection, and it strikes whenever the copy
                // channel drains before the client has queued more data, which
                // on an otherwise idle connection is immediately.
                *pending_copy_in = Some(rcv);
                drain_copy_in(pending_copy_in, write_buf);
            }
        }
    }
    Ok(())
}

#[cold]
fn terminate_connection(stream: &mut TcpStream) {
    let mut request = BytesMut::new();
    frontend::terminate(&mut request);
    stream.write_all(&request.freeze()).ok();
    stream.shutdown(std::net::Shutdown::Both).ok();
}

#[inline]
fn connection_loop(
    stream: &mut TcpStream,
    req_queue: Arc<Queue<Request>>,
    mut params: HashMap<String, String>,
    notifications: Arc<Notifications>,
    shutdown: &AtomicBool,
) -> Result<(), Error> {
    let mut read_buf = BytesMut::with_capacity(IO_BUF_SIZE);
    let mut write_buf = BytesMut::with_capacity(IO_BUF_SIZE);
    let mut rsp_queue = VecDeque::with_capacity(512);
    let mut pending_copy_in: Option<CopyInReceiver> = None;

    let mut io_events = 1; // allow read
    loop {
        // Cooperative shutdown, set by Connection::drop. Exiting HERE -
        // rather than being cancelled from outside - is what guarantees the
        // stream is dropped on this stack with destructors run.
        if shutdown.load(Ordering::Acquire) {
            return Ok(());
        }
        let inner_stream = stream.inner_mut();

        process_req(
            &req_queue,
            &mut rsp_queue,
            &mut write_buf,
            &mut pending_copy_in,
        )
        .map_err(Error::io)?;
        // An in-flight copy may have had more data queued since the last pass.
        let copying = pending_copy_in.is_some();
        drain_copy_in(&mut pending_copy_in, &mut write_buf);
        if copying && pending_copy_in.is_none() {
            // The copy ended on this pass. Requests queued behind it were held back above, and
            // their wake-up has been spent: send them now, or they wait for unrelated socket
            // activity (forever, when the copy never started and the server has nothing more
            // to say).
            process_req(
                &req_queue,
                &mut rsp_queue,
                &mut write_buf,
                &mut pending_copy_in,
            )
            .map_err(Error::io)?;
        }
        nonblock_write(inner_stream, &mut write_buf).map_err(Error::io)?;

        let mut read_blocked = true;
        if io_events & 1 != 0 {
            read_blocked = nonblock_read(inner_stream, &mut read_buf).map_err(Error::io)?;
            decode_messages(&mut read_buf, &mut rsp_queue, &mut params, &notifications)?;
        }

        io_events = if read_blocked { stream.wait_io() } else { 1 }
    }
}

impl Connection {
    pub(crate) fn new(mut stream: TcpStream, parameters: HashMap<String, String>) -> Connection {
        use std::os::fd::AsRawFd;
        let id = stream.as_raw_fd() as usize;
        let waker = Arc::new(stream.waker());

        let req_queue = Arc::new(Queue::new());
        let req_queue_dup = req_queue.clone();
        let notifications = Arc::new(Notifications::new());
        let notifications_dup = notifications.clone();
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_dup = shutdown.clone();
        let io_handle = go!(move || {
            let waiters = notifications_dup.clone();
            if let Err(e) = connection_loop(
                &mut stream,
                req_queue_dup,
                parameters,
                notifications_dup,
                &shutdown_dup,
            ) {
                log::error!("connection error = {:?}", e);
            }
            // On BOTH exit paths: send the protocol Terminate and close the
            // socket, on this coroutine-s own stack. This is what releases the
            // server backend the moment the client goes away, instead of at
            // process exit.
            terminate_connection(&mut stream);
            waiters.close();
        });

        Connection {
            _io_handle: io_handle,
            req_queue,
            notifications,
            waker,
            shutdown,
            id,
        }
    }

    /// send a request to the connection
    #[inline]
    pub fn send(&self, req: Request) {
        self.req_queue.push(req);
        self.waker.wakeup();
    }

    #[inline]
    pub fn id(&self) -> usize {
        self.id
    }

    /// Waker for the connection coroutine.
    ///
    /// `send` wakes the loop when a request is queued. A copy-in streams its
    /// data through a separate channel, so it must do the same, or the loop
    /// stays parked in `wait_io` with data waiting to be written.
    #[inline]
    pub fn waker(&self) -> Arc<WaitIoWaker> {
        self.waker.clone()
    }

    /// Asynchronous notifications received from the server.
    ///
    /// Populated by `LISTEN`; see [`crate::Client::notifications`].
    #[inline]
    pub(crate) fn notifications(&self) -> &Notifications {
        &self.notifications
    }

    /// Whether the connection coroutine has exited: the connection failed or
    /// the server closed it, so no request can complete any more.
    #[inline]
    pub fn is_closed(&self) -> bool {
        // The coroutine closes its notification queue when the loop exits.
        self.notifications.is_closed()
    }
}

#[cfg(test)]
mod notification_signal_tests {
    use super::Notifications;
    use std::time::Duration;

    #[test]
    fn timed_out_waits_still_wake() {
        let n = Notifications::new();
        for _ in 0..1000 {
            assert!(!n.wait(Duration::from_millis(1)));
        }
        n.wake();
        assert!(n.wait(Duration::from_millis(100)));
    }

    #[test]
    fn wake_ups_coalesce_into_one_unit() {
        let n = Notifications::new();
        for _ in 0..1000 {
            n.wake();
        }
        assert!(n.wait(Duration::from_millis(100)));
        assert!(
            !n.wait(Duration::from_millis(5)),
            "only one unit is ever queued"
        );
        n.wake();
        assert!(n.wait(Duration::from_millis(100)), "wakes again once taken");
    }
}
