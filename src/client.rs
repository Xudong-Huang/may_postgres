use crate::cancel_query;
use crate::codec::BackendMessages;
use crate::config::Host;
use crate::connection::{Connection, Request, RequestMessages, ResponseResult, ResponseSender};
use crate::copy_out::CopyOutStream;
use crate::query::RowStream;
use crate::simple_query::SimpleQueryStream;
use crate::types::{Oid, ToSql, Type};
use crate::{
    copy_in, copy_out, prepare, query, simple_query, CancelToken, CopyInSink, Error, Notification,
    Row, SimpleQueryMessage, Statement, ToStatement, Transaction, TransactionBuilder,
};
use bytes::{Buf, BytesMut};
use fallible_iterator::FallibleIterator;
use may::sync::spsc;
use postgres_protocol::message::backend::Message;
use spin::Mutex;

use std::cell::{Cell, UnsafeCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

pub struct Responses {
    tag: usize,
    cur: BackendMessages,
    rx: Rc<spsc::Receiver<ResponseResult>>,
}

impl Responses {
    #[inline]
    pub fn next(&mut self) -> Result<Message, Error> {
        loop {
            match self.cur.next().map_err(Error::parse)? {
                Some((_, Message::ErrorResponse(body))) => return Err(Error::db(body)),
                Some((_, message)) => return Ok(message),
                None => match self.rx.recv() {
                    Ok(Ok(messages)) => {
                        if messages.tag != self.tag {
                            continue;
                        }
                        self.cur = messages
                    }
                    // The connection died while this request was queued or in flight.
                    Ok(Err(e)) => return Err(e),
                    Err(_) => return Err(Error::closed()),
                },
            }
        }
    }
}

struct State {
    typeinfo: Option<Statement>,
    typeinfo_composite: Option<Statement>,
    typeinfo_enum: Option<Statement>,
    types: HashMap<Oid, Type>,
}

pub struct InnerClient {
    pub(crate) sender: Connection,
    state: Mutex<State>,
}

struct CoChannel {
    tag: Cell<usize>,
    rx: Rc<spsc::Receiver<ResponseResult>>,
    tx: ResponseSender,
}

impl CoChannel {
    fn sender(&self) -> ResponseSender {
        // The response channel is genuinely single-producer (the connection
        // loop) and single-consumer (this client handle), so it is an spsc
        // channel. Its Sender is !Sync - its push is unsynchronised - so it
        // crosses to the io coroutine inside an Arc<Mutex>; the lock is
        // uncontended because that loop is the only place that pushes.
        self.tx.clone()
    }

    fn tag(&self) -> usize {
        let tag = self.tag.get();
        self.tag.set(tag + 1);
        tag
    }

    fn receiver(&self) -> Rc<spsc::Receiver<ResponseResult>> {
        self.rx.clone()
    }
}

impl InnerClient {
    /// ignore the result
    pub fn raw_send(&self, messages: RequestMessages) -> Result<(), Error> {
        let (sender, _rx) = spsc::channel();
        let request = Request::new(0, messages, Arc::new(Mutex::new(sender)));
        self.sender.send(request);
        Ok(())
    }

    pub fn typeinfo(&self) -> Option<Statement> {
        self.state.lock().typeinfo.clone()
    }

    pub fn set_typeinfo(&self, statement: &Statement) {
        self.state.lock().typeinfo = Some(statement.clone());
    }

    pub fn typeinfo_composite(&self) -> Option<Statement> {
        self.state.lock().typeinfo_composite.clone()
    }

    pub fn set_typeinfo_composite(&self, statement: &Statement) {
        self.state.lock().typeinfo_composite = Some(statement.clone());
    }

    pub fn typeinfo_enum(&self) -> Option<Statement> {
        self.state.lock().typeinfo_enum.clone()
    }

    pub fn set_typeinfo_enum(&self, statement: &Statement) {
        self.state.lock().typeinfo_enum = Some(statement.clone());
    }

    pub fn type_(&self, oid: Oid) -> Option<Type> {
        self.state.lock().types.get(&oid).cloned()
    }

    pub fn set_type(&self, oid: Oid, type_: &Type) {
        self.state.lock().types.insert(oid, type_.clone());
    }
}

#[derive(Clone)]
pub(crate) struct SocketConfig {
    pub host: Host,
    pub port: u16,
    pub connect_timeout: Option<Duration>,
    pub socket: crate::connect_socket::SocketOptions,
}

/// An asynchronous PostgreSQL client.
///
/// The client is one half of what is returned when a connection is established. Users interact with the database
/// through this client object.
pub struct Client {
    inner: Arc<InnerClient>,
    socket_config: Option<SocketConfig>,
    process_id: i32,
    secret_key: i32,
    buf: UnsafeCell<BytesMut>,
    co_ch: CoChannel,
}

// Client is Send but not Sync
unsafe impl Send for Client {}

impl Clone for Client {
    fn clone(&self) -> Client {
        let co_ch = {
            let (tx, rx) = spsc::channel();
            let rx = Rc::new(rx);
            let tag = Cell::new(0);
            CoChannel {
                tag,
                rx,
                tx: Arc::new(Mutex::new(tx)),
            }
        };
        Client {
            inner: self.inner.clone(),
            socket_config: self.socket_config.clone(),
            process_id: self.process_id,
            secret_key: self.secret_key,
            buf: UnsafeCell::new(BytesMut::with_capacity(4096 * 16)),
            co_ch,
        }
    }
}

impl Client {
    /// Asynchronous notifications delivered by the server.
    ///
    /// A connection receives notifications after subscribing with `LISTEN`;
    /// another session raises them with `NOTIFY` or `pg_notify()`. Before this
    /// existed the connection decoded `NotificationResponse` and discarded it,
    /// so `LISTEN` could be issued but nothing could ever be observed.
    ///
    /// The queue is unbounded and is only drained by the caller, so a client
    /// that issues `LISTEN` and never reads will grow it without limit. Poll it
    /// as part of the same loop that does the work, or wait for the next
    /// notification with [`Client::next_notification`]:
    ///
    /// ```no_run
    /// # fn main() -> Result<(), may_postgres::Error> {
    /// let client = may_postgres::connect("host=localhost user=postgres")?;
    /// client.batch_execute("LISTEN my_channel")?;
    ///
    /// loop {
    ///     // Any round trip lets the connection surface pending notifications.
    ///     client.batch_execute("SELECT 1")?;
    ///     while let Some(notification) = client.notifications().pop() {
    ///         println!("{}: {}", notification.channel(), notification.payload());
    ///     }
    /// }
    /// # }
    /// ```
    #[inline]
    pub fn notifications(&self) -> &may::queue::mpsc::Queue<Notification> {
        self.inner.sender.notifications().queue()
    }

    /// Wait up to `timeout` for the next notification.
    ///
    /// Returns as soon as one is queued (or immediately if one already is),
    /// parking the coroutine (or thread) in the meantime, so a `LISTEN`
    /// consumer needs no polling interval. Returns `None` when `timeout`
    /// passes with nothing delivered, or when the connection has closed and
    /// nothing is left in the queue.
    ///
    /// ```no_run
    /// # fn main() -> Result<(), may_postgres::Error> {
    /// # use std::time::Duration;
    /// let client = may_postgres::connect("host=localhost user=postgres")?;
    /// client.batch_execute("LISTEN my_channel")?;
    ///
    /// loop {
    ///     if let Some(n) = client.next_notification(Duration::from_secs(1)) {
    ///         println!("{}: {}", n.channel(), n.payload());
    ///     }
    /// }
    /// # }
    /// ```
    pub fn next_notification(&self, timeout: std::time::Duration) -> Option<Notification> {
        let notifications = self.inner.sender.notifications();
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(n) = notifications.queue().pop() {
                return Some(n);
            }
            if notifications.is_closed() {
                // Pass the wake-up on, so every waiter on this connection
                // returns rather than one of them.
                notifications.ready().post();
                return notifications.queue().pop();
            }
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return notifications.queue().pop();
            }
            // may keeps park timeouts in whole milliseconds and, up to 0.3.51,
            // truncates a shorter one to "no timeout", so a wait under 1 ms
            // would never return: never ask for less than 1 ms.
            let left = left.max(std::time::Duration::from_millis(1));
            if !notifications.ready().wait_timeout(left) {
                return notifications.queue().pop();
            }
            // A permit can outnumber queued notifications when the queue was
            // also drained with `notifications()`; loop and re-check.
        }
    }

    pub(crate) fn new(sender: Connection, process_id: i32, secret_key: i32) -> Client {
        let co_ch = {
            let (tx, rx) = spsc::channel();
            let rx = Rc::new(rx);
            let tag = Cell::new(0);
            CoChannel {
                tag,
                rx,
                tx: Arc::new(Mutex::new(tx)),
            }
        };
        Client {
            inner: Arc::new(InnerClient {
                sender,
                state: Mutex::new(State {
                    typeinfo: None,
                    typeinfo_composite: None,
                    typeinfo_enum: None,
                    types: HashMap::new(),
                    // buf: BytesMut::new(),
                }),
            }),
            socket_config: None,
            process_id,
            secret_key,
            buf: UnsafeCell::new(BytesMut::with_capacity(4096)),
            co_ch,
        }
    }

    /// Waker for this client's connection coroutine, so a streaming request
    /// can nudge the loop after queuing data outside the request queue.
    pub(crate) fn connection_waker(&self) -> std::sync::Arc<may::io::WaitIoWaker> {
        self.inner.sender.waker()
    }

    pub(crate) fn inner(&self) -> &Arc<InnerClient> {
        &self.inner
    }

    pub(crate) fn set_socket_config(&mut self, socket_config: SocketConfig) {
        self.socket_config = Some(socket_config);
    }

    /// Creates a new prepared statement.
    ///
    /// Prepared statements can be executed repeatedly, and may contain query parameters (indicated by `$1`, `$2`, etc),
    /// which are set when executed. Prepared statements can only be used with the connection that created them.
    pub fn prepare(&self, query: &str) -> Result<Statement, Error> {
        self.prepare_typed(query, &[])
    }

    /// Like `prepare`, but allows the types of query parameters to be explicitly specified.
    ///
    /// The list of types may be smaller than the number of parameters - the types of the remaining parameters will be
    /// inferred. For example, `client.prepare_typed(query, &[])` is equivalent to `client.prepare(query)`.
    pub fn prepare_typed(&self, query: &str, parameter_types: &[Type]) -> Result<Statement, Error> {
        prepare::prepare(self, query, parameter_types)
    }

    /// Executes a statement, returning a vector of the resulting rows.
    ///
    /// A statement may contain parameters, specified by `$n`, where `n` is the index of the parameter of the list
    /// provided, 1-indexed.
    ///
    /// The `statement` argument can either be a `Statement`, or a raw query string. If the same statement will be
    /// repeatedly executed (perhaps with different query parameters), consider preparing the statement up front
    /// with the `prepare` method.
    ///
    /// # Panics
    ///
    /// Panics if the number of parameters provided does not match the number expected.
    pub fn query<T>(&self, statement: &T, params: &[&dyn ToSql]) -> Result<Vec<Row>, Error>
    where
        T: ?Sized + ToStatement,
    {
        self.query_raw(statement, params)?.collect()
    }

    /// Executes a statement which returns a single row, returning it.
    ///
    /// Returns an error if the query does not return exactly one row.
    ///
    /// A statement may contain parameters, specified by `$n`, where `n` is the index of the parameter of the list
    /// provided, 1-indexed.
    ///
    /// The `statement` argument can either be a `Statement`, or a raw query string. If the same statement will be
    /// repeatedly executed (perhaps with different query parameters), consider preparing the statement up front
    /// with the `prepare` method.
    ///
    /// # Panics
    ///
    /// Panics if the number of parameters provided does not match the number expected.
    pub fn query_one<T>(&self, statement: &T, params: &[&dyn ToSql]) -> Result<Row, Error>
    where
        T: ?Sized + ToStatement,
    {
        let mut stream = self.query_raw(statement, params)?;

        let row = match stream.next().transpose()? {
            Some(row) => row,
            None => return Err(Error::row_count()),
        };

        if stream.next().transpose()?.is_some() {
            return Err(Error::row_count());
        }

        Ok(row)
    }

    /// Executes a statements which returns zero or one rows, returning it.
    ///
    /// Returns an error if the query returns more than one row.
    ///
    /// A statement may contain parameters, specified by `$n`, where `n` is the index of the parameter of the list
    /// provided, 1-indexed.
    ///
    /// The `statement` argument can either be a `Statement`, or a raw query string. If the same statement will be
    /// repeatedly executed (perhaps with different query parameters), consider preparing the statement up front
    /// with the `prepare` method.
    ///
    /// # Panics
    ///
    /// Panics if the number of parameters provided does not match the number expected.
    pub fn query_opt<T>(&self, statement: &T, params: &[&dyn ToSql]) -> Result<Option<Row>, Error>
    where
        T: ?Sized + ToStatement,
    {
        let mut stream = self.query_raw(statement, params)?;

        let row = match stream.next().transpose()? {
            Some(row) => row,
            None => return Ok(None),
        };

        if stream.next().transpose()?.is_some() {
            return Err(Error::row_count());
        }

        Ok(Some(row))
    }

    /// The maximally flexible version of [`query`].
    ///
    /// A statement may contain parameters, specified by `$n`, where `n` is the index of the parameter of the list
    /// provided, 1-indexed.
    ///
    /// The `statement` argument can either be a `Statement`, or a raw query string. If the same statement will be
    /// repeatedly executed (perhaps with different query parameters), consider preparing the statement up front
    /// with the `prepare` method.
    ///
    /// # Panics
    ///
    /// Panics if the number of parameters provided does not match the number expected.
    ///
    /// [`query`]: #method.query
    pub fn query_raw<T>(&self, statement: &T, params: &[&dyn ToSql]) -> Result<RowStream, Error>
    where
        T: ?Sized + ToStatement,
    {
        let statement = statement.__convert().into_statement(self)?;
        query::query(self, statement, params)
    }

    /// Executes a statement, returning the number of rows modified.
    ///
    /// A statement may contain parameters, specified by `$n`, where `n` is the index of the parameter of the list
    /// provided, 1-indexed.
    ///
    /// The `statement` argument can either be a `Statement`, or a raw query string. If the same statement will be
    /// repeatedly executed (perhaps with different query parameters), consider preparing the statement up front
    /// with the `prepare` method.
    ///
    /// If the statement does not modify any rows (e.g. `SELECT`), 0 is returned.
    ///
    /// # Panics
    ///
    /// Panics if the number of parameters provided does not match the number expected.
    pub fn execute<T>(&self, statement: &T, params: &[&dyn ToSql]) -> Result<u64, Error>
    where
        T: ?Sized + ToStatement,
    {
        self.execute_raw(statement, params)
    }

    /// The maximally flexible version of [`execute`].
    ///
    /// A statement may contain parameters, specified by `$n`, where `n` is the index of the parameter of the list
    /// provided, 1-indexed.
    ///
    /// The `statement` argument can either be a `Statement`, or a raw query string. If the same statement will be
    /// repeatedly executed (perhaps with different query parameters), consider preparing the statement up front
    /// with the `prepare` method.
    ///
    /// # Panics
    ///
    /// Panics if the number of parameters provided does not match the number expected.
    ///
    /// [`execute`]: #method.execute
    pub fn execute_raw<T>(&self, statement: &T, params: &[&dyn ToSql]) -> Result<u64, Error>
    where
        T: ?Sized + ToStatement,
    {
        let statement = statement.__convert().into_statement(self)?;
        query::execute(self, statement, params)
    }

    /// Executes a `COPY FROM STDIN` statement, returning a sink used to write the copy data.
    ///
    /// PostgreSQL does not support parameters in `COPY` statements, so this method does not take any. The copy *must*
    /// be explicitly completed via the `Sink::close` or `finish` methods. If it is not, the copy will be aborted.
    ///
    /// # Panics
    ///
    /// Panics if the statement contains parameters.
    pub fn copy_in<T, U>(&self, statement: &T) -> Result<CopyInSink<U>, Error>
    where
        T: ?Sized + ToStatement,
        U: Buf + 'static + Send,
    {
        let statement = statement.__convert().into_statement(self)?;
        copy_in::copy_in(self, statement)
    }

    /// Executes a `COPY TO STDOUT` statement, returning a stream of the resulting data.
    ///
    /// PostgreSQL does not support parameters in `COPY` statements, so this method does not take any.
    ///
    /// # Panics
    ///
    /// Panics if the statement contains parameters.
    pub fn copy_out<T>(&self, statement: &T) -> Result<CopyOutStream, Error>
    where
        T: ?Sized + ToStatement,
    {
        let statement = statement.__convert().into_statement(self)?;
        copy_out::copy_out(self, statement)
    }

    /// Executes a sequence of SQL statements using the simple query protocol, returning the resulting rows.
    ///
    /// Statements should be separated by semicolons. If an error occurs, execution of the sequence will stop at that
    /// point. The simple query protocol returns the values in rows as strings rather than in their binary encodings,
    /// so the associated row type doesn't work with the `FromSql` trait. Rather than simply returning a list of the
    /// rows, this method returns a list of an enum which indicates either the completion of one of the commands,
    /// or a row of data. This preserves the framing between the separate statements in the request.
    ///
    /// # Warning
    ///
    /// Prepared statements should be use for any query which contains user-specified data, as they provided the
    /// functionality to safely embed that data in the request. Do not form statements via string concatenation and pass
    /// them to this method!
    pub fn simple_query(&self, query: &str) -> Result<Vec<SimpleQueryMessage>, Error> {
        self.simple_query_raw(query)?.collect()
    }

    pub(crate) fn simple_query_raw(&self, query: &str) -> Result<SimpleQueryStream, Error> {
        simple_query::simple_query(self, query)
    }

    /// Executes a sequence of SQL statements using the simple query protocol.
    ///
    /// Statements should be separated by semicolons. If an error occurs, execution of the sequence will stop at that
    /// point. This is intended for use when, for example, initializing a database schema.
    ///
    /// # Warning
    ///
    /// Prepared statements should be use for any query which contains user-specified data, as they provided the
    /// functionality to safely embed that data in the request. Do not form statements via string concatenation and pass
    /// them to this method!
    pub fn batch_execute(&self, query: &str) -> Result<(), Error> {
        simple_query::batch_execute(self, query)
    }

    /// Begins a new database transaction.
    ///
    /// The transaction will roll back by default - use the `commit` method to commit it.
    pub fn transaction(&mut self) -> Result<Transaction<'_>, Error> {
        self.batch_execute("BEGIN")?;
        Ok(Transaction::new(self))
    }

    /// Returns a builder for a transaction with custom settings.
    ///
    /// Unlike the `transaction` method, the builder can be used to control the transaction's isolation level and other
    /// attributes.
    pub fn build_transaction(&mut self) -> TransactionBuilder<'_> {
        TransactionBuilder::new(self)
    }

    /// Constructs a cancellation token that can later be used to request
    /// cancellation of a query running on the connection associated with
    /// this client.
    pub fn cancel_token(&self) -> CancelToken {
        CancelToken {
            socket_config: self.socket_config.clone(),
            process_id: self.process_id,
            secret_key: self.secret_key,
        }
    }

    /// Attempts to cancel an in-progress query.
    ///
    /// The server provides no information about whether a cancellation attempt was successful or not. An error will
    /// only be returned if the client was unable to connect to the database.
    ///
    pub fn cancel_query(&self) -> Result<(), Error> {
        cancel_query::cancel_query(self.socket_config.clone(), self.process_id, self.secret_key)
    }

    /// Determines if the connection to the server has already closed.
    ///
    /// In that case, all future queries will fail.
    pub fn is_closed(&self) -> bool {
        self.inner.sender.is_closed()
    }

    #[inline]
    pub(crate) fn with_buf<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut BytesMut) -> R,
    {
        let buf = unsafe { &mut *self.buf.get() };
        // Every caller splits off what it encoded, so the buffer is empty here unless an earlier
        // encode failed half-way (a parameter whose ToSql failed after the Bind header was
        // written). Those bytes must not lead the next request: the server would read a broken
        // message and end the session.
        buf.clear();
        let rem = buf.capacity() - buf.len();
        if rem < 512 {
            buf.reserve(4096 * 4 - rem);
        }
        f(buf)
    }

    #[inline]
    pub(crate) fn send(&self, messages: RequestMessages) -> Result<Responses, Error> {
        let tag = self.co_ch.tag();
        let sender = self.co_ch.sender();
        let request = Request::new(tag, messages, sender);
        self.inner.sender.send(request);

        Ok(Responses {
            tag,
            cur: BackendMessages::empty(tag),
            rx: self.co_ch.receiver(),
        })
    }

    /// connection id
    #[inline]
    pub fn id(&self) -> usize {
        self.inner.sender.id()
    }
}
