//! Public Flight SQL RPCs. Cluster task and exchange RPCs stay on their own listener.
use super::{
    execution_status, metadata,
    sessions::{ConnectionSession, FlightSqlSession, PreparedStatement, Sessions},
    FlightQueries, Limits,
};
use crate::{BasicAuthenticator, ServerTls};
use arneb_engine::Engine;
use arrow::datatypes::Schema;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, Any, Command, ProstMessageExt,
};
use arrow_flight::{
    Action, ActionType, CancelFlightInfoRequest, Criteria, Empty, FlightData, FlightDescriptor,
    FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, PollInfo, PutResult,
    SchemaAsIpc, SchemaResult, Ticket,
};
use futures::{
    stream::{self, BoxStream},
    StreamExt, TryStreamExt,
};
use prost::Message;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::server::TlsStream;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, Streaming};

type RpcStream<T> = BoxStream<'static, Result<T, Status>>;
const CREATE: &str = "CreatePreparedStatement";
const CLOSE: &str = "ClosePreparedStatement";
const CANCEL: &str = "CancelFlightInfo";
const LOGOUT: &str = "CloseSession";

// Keep accepting when every pending peer is idle. Poll completed handshakes
// first, then replace the oldest incomplete one under pressure. Dropping the
// incoming stream also closes all pending sockets on shutdown.
fn tls_incoming(
    listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
) -> impl futures::Stream<Item = std::io::Result<TlsStream<TcpStream>>> {
    use std::collections::VecDeque;
    use std::future::Future;
    use tokio::time::{timeout, Timeout};

    const MAX_PENDING: usize = 64;
    type Handshake = Pin<Box<Timeout<tokio_rustls::Accept<TcpStream>>>>;
    let mut pending = VecDeque::<Handshake>::new();

    stream::poll_fn(move |cx: &mut Context<'_>| {
        let mut index = 0;

        while index < pending.len() {
            match pending[index].as_mut().poll(cx) {
                Poll::Pending => index += 1,
                Poll::Ready(result) => {
                    pending.remove(index);

                    match result {
                        Ok(Ok(stream)) => return Poll::Ready(Some(Ok(stream))),
                        Ok(Err(error)) => {
                            tracing::debug!(%error, "Flight SQL TLS connection failed")
                        }
                        Err(_) => tracing::debug!("Flight SQL TLS handshake timed out"),
                    }
                }
            }
        }

        match listener.poll_accept(cx) {
            Poll::Ready(Ok((socket, _))) => {
                if pending.len() == MAX_PENDING {
                    pending.pop_front();
                }

                pending.push_back(Box::pin(timeout(
                    Duration::from_secs(10),
                    acceptor.accept(socket),
                )));
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Ready(Err(error)) => Poll::Ready(Some(Err(error))),
            Poll::Pending => Poll::Pending,
        }
    })
}

// Attach a fresh session to each accepted connection, including TLS connections.
struct ClientIo<T> {
    io: T,
    session: Arc<ConnectionSession>,
}

impl<T> tonic::transport::server::Connected for ClientIo<T> {
    type ConnectInfo = Arc<ConnectionSession>;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.session.clone()
    }
}

impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for ClientIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for ClientIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// Client Flight SQL endpoint over the same engine as pgwire and Trino.
#[derive(Clone)]
pub struct FlightSqlServer {
    queries: FlightQueries,
    auth: Option<BasicAuthenticator>,
    sessions: Arc<Sessions>,
}

fn invalid() -> Status {
    Status::invalid_argument("invalid Flight SQL message")
}

pub(super) fn command(data: &[u8]) -> Result<Command, Status> {
    Command::try_from(Any::decode(data).map_err(|_: prost::DecodeError| invalid())?)
        .map_err(|_: arrow::error::ArrowError| invalid())
}

fn schema_result(schema: &Schema) -> Result<SchemaResult, Status> {
    SchemaAsIpc::new(schema, &Default::default())
        .try_into()
        .map_err(|_: arrow::error::ArrowError| Status::internal("could not encode schema"))
}

pub(super) fn unpack<T: ProstMessageExt + Default>(data: &[u8]) -> Result<T, Status> {
    Any::decode(data)
        .map_err(|_: prost::DecodeError| invalid())?
        .unpack::<T>()
        .map_err(|_: arrow::error::ArrowError| invalid())?
        .ok_or_else(invalid)
}

fn no_transaction(transaction: bool) -> Result<(), Status> {
    if transaction {
        Err(Status::unimplemented("transactions are not supported"))
    } else {
        Ok(())
    }
}

impl FlightSqlServer {
    /// Construct one registry shared by all connections to the listener.
    pub fn from_engine(engine: &Engine, auth: Option<BasicAuthenticator>) -> Self {
        Self {
            queries: FlightQueries::new(engine, Limits::default()),
            auth,
            sessions: Default::default(),
        }
    }

    fn client_io<T>(&self, io: T) -> ClientIo<T> {
        ClientIo {
            io,
            session: Arc::new(ConnectionSession::new(self.sessions.clone())),
        }
    }

    fn caller<T>(&self, request: &Request<T>) -> Result<FlightSqlSession, Status> {
        self.sessions.caller(self.auth.as_ref(), request)
    }

    fn metadata_schema(
        &self,
        session: &arneb_engine::Session,
        command: Command,
    ) -> Result<arrow::datatypes::SchemaRef, Status> {
        self.queries
            .engine
            .session_catalogs(session)
            .map_err(execution_status)?;

        metadata::schema(command)
    }

    /// Serve HTTP/2 on an already bound client port. Password mode requires TLS.
    pub async fn serve(
        &self,
        listener: TcpListener,
        tls: Option<&ServerTls>,
        shutdown: impl std::future::Future<Output = ()> + Send,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.auth.is_some() && tls.is_none() {
            return Err("Flight SQL password authentication requires TLS".into());
        }

        let service = FlightServiceServer::new(self.clone());
        let server = tonic::transport::Server::builder().add_service(service);

        let (stop, stopping) = tokio::sync::oneshot::channel();
        let stopped = async {
            let _ = stopping.await;
        };

        let serve = async move {
            if let Some(tls) = tls {
                let acceptor = tls.flight_sql_acceptor();
                let incoming = tls_incoming(listener, acceptor);
                server
                    .serve_with_incoming_shutdown(
                        incoming.map_ok(|io: TlsStream<TcpStream>| self.client_io(io)),
                        stopped,
                    )
                    .await
            } else {
                let incoming = TcpListenerStream::new(listener);
                server
                    .serve_with_incoming_shutdown(
                        incoming.map_ok(|io: TcpStream| self.client_io(io)),
                        stopped,
                    )
                    .await
            }
        };

        tokio::pin!(serve, shutdown);
        let mut reap = tokio::time::interval(Duration::from_secs(60));

        loop {
            tokio::select! {
                result = &mut serve => {
                    self.queries.shutdown().await;
                    return result.map_err(Into::into);
                }
                _ = &mut shutdown => break,
                _ = reap.tick() => self.sessions.reap(),
            }
        }

        let _ = stop.send(());
        let drained = tokio::time::timeout(Duration::from_secs(5), &mut serve).await;
        self.queries.shutdown().await;

        if let Ok(result) = drained {
            result?;
        }

        Ok(())
    }
}

#[tonic::async_trait]
impl FlightService for FlightSqlServer {
    type HandshakeStream = RpcStream<HandshakeResponse>;
    type ListFlightsStream = RpcStream<FlightInfo>;
    type DoGetStream = RpcStream<FlightData>;
    type DoPutStream = RpcStream<PutResult>;
    type DoActionStream = RpcStream<arrow_flight::Result>;
    type ListActionsStream = RpcStream<ActionType>;
    type DoExchangeStream = RpcStream<FlightData>;

    async fn handshake(
        &self,
        req: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        let mut response = Response::new(stream::iter([Ok(HandshakeResponse::default())]).boxed());

        if let Some(auth) = &self.auth {
            let token = self.sessions.login(auth, &req).await?;
            let mut header = tonic::metadata::MetadataValue::try_from(format!("Bearer {token}"))
                .map_err(|_: tonic::metadata::errors::InvalidMetadataValue| {
                    Status::internal("invalid session")
                })?;
            header.set_sensitive(true);
            response.metadata_mut().insert("authorization", header);
        }

        Ok(response)
    }

    async fn get_flight_info(
        &self,
        req: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let caller = self.caller(&req)?;
        let session = caller.engine_session();
        let queries = self.queries.scoped(&caller);
        let desc = req.into_inner();
        let cmd = command(&desc.cmd)?;

        let info = match cmd {
            Command::CommandStatementQuery(query) => {
                no_transaction(query.transaction_id.is_some())?;

                queries.submit(&session, &query.query, desc).await?
            }
            Command::CommandPreparedStatementQuery(query) => {
                let (template, binding) = self.sessions.with_statement(
                    &caller,
                    &query.prepared_statement_handle,
                    |stmt: &mut PreparedStatement| {
                        if stmt.bound.is_none() && !stmt.parameters.fields().is_empty() {
                            return Err(Status::failed_precondition(
                                "bind parameters with DoPut before execution",
                            ));
                        }

                        Ok((stmt.template.sql().clone(), stmt.bound.clone()))
                    },
                )??;

                queries
                    .submit_query(&session, template, binding, desc)
                    .await?
            }
            _ => {
                let schema = self.metadata_schema(&session, cmd)?;
                let ticket = Ticket::new(desc.cmd.clone());

                FlightInfo::new()
                    .try_with_schema(&schema)
                    .map_err(|_: arrow::error::ArrowError| Status::internal("metadata schema"))?
                    .with_descriptor(desc)
                    .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
            }
        };

        Ok(Response::new(info))
    }

    async fn get_schema(
        &self,
        req: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let caller = self.caller(&req)?;
        let session = caller.engine_session();
        let queries = self.queries.scoped(&caller);
        let cmd = command(&req.get_ref().cmd)?;

        let schema = match cmd {
            Command::CommandStatementQuery(query) => {
                no_transaction(query.transaction_id.is_some())?;

                queries.describe(&session, &query.query, 0).await?.0
            }
            Command::CommandPreparedStatementQuery(query) => {
                let template = self.sessions.with_statement(
                    &caller,
                    &query.prepared_statement_handle,
                    |stmt: &mut PreparedStatement| stmt.template.sql().clone(),
                )?;

                queries.describe(&session, &template, 0).await?.0
            }
            _ => self.metadata_schema(&session, cmd)?,
        };

        Ok(Response::new(schema_result(&schema)?))
    }

    async fn do_get(&self, req: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let caller = self.caller(&req)?;
        let session = caller.engine_session();
        let cmd = command(&req.get_ref().ticket)?;

        if let Command::TicketStatementQuery(ticket) = cmd {
            let output = self.queries.scoped(&caller).claim(&session, &ticket)?;

            return Ok(Response::new(output));
        }

        self.queries
            .scoped(&caller)
            .with_deadline(async {
                let resources =
                    FlightQueries::admit(&self.queries.engine, "Flight SQL metadata", None).await?;

                metadata::fetch(
                    &self.queries.engine,
                    &session,
                    cmd,
                    resources.pool,
                    self.queries.limits.frame_bytes,
                )
                .await
                .map(Response::new)
            })
            .await
    }

    async fn do_action(
        &self,
        req: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let caller = self.caller(&req)?;
        let session = caller.engine_session();
        let queries = self.queries.scoped(&caller);
        let action = req.into_inner();

        let result = match action.r#type.as_str() {
            CREATE => {
                let query: ActionCreatePreparedStatementRequest = unpack(&action.body)?;
                no_transaction(query.transaction_id.is_some())?;

                let template = arneb_engine::ParameterTemplate::parse(&query.query)
                    .map_err(|e: arneb_common::error::ParseError| execution_status(e.into()))?;
                let (schema, parameters) = queries
                    .describe(&session, template.sql(), template.count())
                    .await?;

                let dataset_schema = schema_result(&schema)?.schema;
                let parameter_schema = schema_result(&parameters)?.schema;
                let id = self.sessions.prepare(&caller, template, parameters)?;

                Some(
                    ActionCreatePreparedStatementResult {
                        prepared_statement_handle: id.as_bytes().to_vec().into(),
                        dataset_schema,
                        parameter_schema,
                    }
                    .as_any()
                    .encode_to_vec(),
                )
            }
            CLOSE => {
                let query: ActionClosePreparedStatementRequest = unpack(&action.body)?;
                self.sessions
                    .close_statement(&caller, &query.prepared_statement_handle)?;
                None
            }
            CANCEL => {
                let request = CancelFlightInfoRequest::decode(action.body)
                    .map_err(|_: prost::DecodeError| invalid())?;

                Some(queries.cancel(&session, request).await?.encode_to_vec())
            }
            LOGOUT => {
                self.sessions.logout(&caller);
                queries.stop_queries(Some(caller.owner)).await;

                Some(Vec::new())
            }
            _ => return Err(Status::unimplemented("unsupported Flight SQL action")),
        };

        Ok(Response::new(
            stream::iter(result.map(|b: Vec<u8>| Ok(arrow_flight::Result { body: b.into() })))
                .boxed(),
        ))
    }

    async fn list_actions(
        &self,
        req: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        self.caller(&req)?;

        Ok(Response::new(
            stream::iter(
                [CREATE, CLOSE, CANCEL, LOGOUT]
                    .into_iter()
                    .map(|name: &str| {
                        Ok(ActionType {
                            r#type: name.into(),
                            description: name.into(),
                        })
                    }),
            )
            .boxed(),
        ))
    }

    async fn list_flights(
        &self,
        req: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        self.caller(&req)?;

        Err(Status::unimplemented("list flights"))
    }

    async fn poll_flight_info(
        &self,
        req: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        self.caller(&req)?;

        Err(Status::unimplemented("poll flight info"))
    }

    async fn do_put(
        &self,
        req: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let caller = self.caller(&req)?;

        tokio::time::timeout(
            self.queries.limits.idle_timeout,
            super::parameters::upload_parameters(
                &self.sessions,
                &caller,
                req.into_inner(),
                self.queries.engine.statement_memory_pool(),
            ),
        )
        .await
        .map_err(|_: tokio::time::error::Elapsed| {
            Status::deadline_exceeded("parameter upload timed out")
        })??;

        Ok(Response::new(stream::empty().boxed()))
    }

    async fn do_exchange(
        &self,
        req: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        self.caller(&req)?;

        Err(Status::unimplemented("exchange"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use tonic::transport::Channel;

    #[tokio::test]
    async fn anonymous_disconnect_reclaims_only_that_connections_handles() {
        let engine = Engine::builder(
            Arc::new(arneb_catalog::CatalogManager::new("memory", "default")),
            Arc::new(arneb_connectors::ConnectorRegistry::new()),
        )
        .build();
        let server = FlightSqlServer::from_engine(&engine, None);
        let sessions = server.sessions.clone();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint =
            Channel::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            server
                .serve(listener, None, async { stopped.await.unwrap() })
                .await
        });

        let mut second = FlightSqlServiceClient::new(endpoint.connect().await.unwrap());
        let stmt = second.prepare("SELECT 2".into(), None).await.unwrap();
        {
            let mut first = FlightSqlServiceClient::new(endpoint.connect().await.unwrap());
            let _unclosed = first.prepare("SELECT 1".into(), None).await.unwrap();

            assert_eq!(sessions.count(), 2);
        }

        tokio::time::timeout(Duration::from_secs(3), async {
            while sessions.count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("disconnected session was not removed");

        stmt.close().await.unwrap();
        assert_eq!(sessions.count(), 0);

        drop(second);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}
