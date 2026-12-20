// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod common;

use crate::common::fixture::TestFixture;
use crate::common::server::TestFlightServer;
use crate::common::utils::make_primitive_batch;

use arrow_array::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionBeginTransactionRequest, ActionBeginTransactionResult, ActionEndTransactionRequest,
    CommandStatementIngest, EndTransaction, FallibleRequestStream, ProstMessageExt,
    TableDefinitionOptions, TableExistsOption, TableNotExistOption,
};
use arrow_flight::{
    Action, ActionType, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus,
    FlightClient, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    RenewFlightEndpointRequest, Ticket,
};
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::{IntoStreamingRequest, Request, Response, Status};
use uuid::Uuid;

#[tokio::test]
async fn test_cancel_flight_info_and_renew_flight_endpoint() {
    let fixture = TestFixture::new(FlightSqlServiceImpl::new().service()).await;
    let channel = fixture.channel().await;
    let actions: Vec<_> = FlightClient::new(channel.clone())
        .list_actions()
        .await
        .unwrap()
        .map_ok(|a| a.r#type)
        .try_collect()
        .await
        .unwrap();
    for name in ["CancelFlightInfo", "RenewFlightEndpoint"] {
        assert!(actions.iter().any(|action| action == name));
    }
    let mut client = FlightSqlServiceClient::new(channel);
    client.set_token("test-token".into());
    client.set_header("x-test-header", "test-value");

    let endpoint = FlightEndpoint::new().with_ticket(Ticket::new("original"));
    let info = FlightInfo::new().with_endpoint(endpoint.clone());
    let result = client
        .cancel_flight_info(CancelFlightInfoRequest::new(info))
        .await
        .unwrap();
    assert_eq!(result.status(), CancelStatus::Cancelled);

    let renewed = client
        .renew_flight_endpoint(RenewFlightEndpointRequest::new(endpoint.clone()))
        .await
        .unwrap();
    assert_eq!(
        renewed,
        endpoint.with_expiration_time(prost_types::Timestamp {
            seconds: 42,
            nanos: 0
        })
    );

    let err = client
        .renew_flight_endpoint(RenewFlightEndpointRequest::default())
        .await
        .unwrap_err();
    let FlightError::Tonic(status) = err else {
        panic!("unexpected error: {err}")
    };
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(status.message(), "missing endpoint");
    fixture.shutdown_and_wait().await;
}

#[tokio::test]
async fn test_cancel_flight_info_stream_error() {
    let server = TestFlightServer::new();
    let fixture = TestFixture::new(server.service()).await;
    let mut client = FlightSqlServiceClient::new(fixture.channel().await);
    let result = CancelFlightInfoResult::new(CancelStatus::Cancelled);
    server.set_do_action_response(vec![
        Ok(arrow_flight::Result::new(result.encode_to_vec())),
        Err(Status::data_loss("failed to finish cancellation")),
    ]);

    let err = client
        .cancel_flight_info(CancelFlightInfoRequest::new(FlightInfo::new()))
        .await
        .unwrap_err();
    let FlightError::Tonic(status) = err else {
        panic!("unexpected error: {err}")
    };
    assert_eq!(status.code(), tonic::Code::DataLoss);
    fixture.shutdown_and_wait().await;
}

#[tokio::test]
async fn test_default_flight_action_status() {
    struct DefaultService;

    impl FlightSqlService for DefaultService {
        type FlightService = Self;
    }

    for (name, body) in [
        (
            "CancelFlightInfo",
            CancelFlightInfoRequest::new(FlightInfo::new()).encode_to_vec(),
        ),
        (
            "RenewFlightEndpoint",
            RenewFlightEndpointRequest::new(FlightEndpoint::new()).encode_to_vec(),
        ),
    ] {
        for (body, code) in [
            (body, tonic::Code::Unimplemented),
            (vec![0xff], tonic::Code::InvalidArgument),
        ] {
            let action = Request::new(Action::new(name, body));
            let Err(status) = DefaultService.do_action(action).await else {
                panic!("unexpected success for {name}")
            };
            assert_eq!(status.code(), code, "{name}");
        }
    }
}

#[tokio::test]
async fn test_flight_actions_preserve_custom_fallback() {
    struct FallbackService;

    #[tonic::async_trait]
    impl FlightSqlService for FallbackService {
        type FlightService = Self;

        async fn list_custom_actions(&self) -> Option<Vec<Result<ActionType, Status>>> {
            Some(vec![Ok(ActionType {
                r#type: "RenewFlightEndpoint".into(),
                description: "Custom renewal".into(),
            })])
        }

        async fn do_action_fallback(
            &self,
            request: Request<Action>,
        ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
            let Action { r#type, body } = request.into_inner();
            let output = [
                arrow_flight::Result::new(r#type),
                arrow_flight::Result::new(body),
            ];
            Ok(Response::new(Box::pin(futures::stream::iter(
                output.map(Ok),
            ))))
        }
    }

    let fixture = TestFixture::new(FlightServiceServer::new(FallbackService)).await;
    let channel = fixture.channel().await;
    let mut client = FlightSqlServiceClient::new(channel.clone());
    let actions: Vec<_> = FlightClient::new(channel)
        .list_actions()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    for name in ["CancelFlightInfo", "RenewFlightEndpoint"] {
        assert_eq!(actions.iter().filter(|a| a.r#type == name).count(), 1);
    }
    assert!(
        actions
            .iter()
            .any(|a| a.r#type == "RenewFlightEndpoint" && a.description == "Custom renewal")
    );

    for action in [
        Action::new(
            "CancelFlightInfo",
            CancelFlightInfoRequest::new(FlightInfo::new()).encode_to_vec(),
        ),
        Action::new(
            "RenewFlightEndpoint",
            RenewFlightEndpointRequest::new(FlightEndpoint::new()).encode_to_vec(),
        ),
        Action::new("CancelFlightInfo", vec![0xff]),
        Action::new("RenewFlightEndpoint", vec![0xff]),
        Action::new("CustomAction", "custom body"),
    ] {
        let results: Vec<_> = client
            .do_action(action.clone())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            results,
            [
                arrow_flight::Result::new(action.r#type),
                arrow_flight::Result::new(action.body)
            ]
        );
    }
    fixture.shutdown_and_wait().await;
}

#[tokio::test]
pub async fn test_begin_end_transaction() {
    let test_server = FlightSqlServiceImpl::new();
    let fixture = TestFixture::new(test_server.service()).await;
    let channel = fixture.channel().await;
    let mut flight_sql_client = FlightSqlServiceClient::new(channel);

    // begin commit
    let transaction_id = flight_sql_client.begin_transaction().await.unwrap();
    flight_sql_client
        .end_transaction(transaction_id, EndTransaction::Commit)
        .await
        .unwrap();

    // begin rollback
    let transaction_id = flight_sql_client.begin_transaction().await.unwrap();
    flight_sql_client
        .end_transaction(transaction_id, EndTransaction::Rollback)
        .await
        .unwrap();

    // unknown transaction id
    let transaction_id = "UnknownTransactionId".to_string().into();
    assert!(
        flight_sql_client
            .end_transaction(transaction_id, EndTransaction::Commit)
            .await
            .is_err()
    );
}

#[tokio::test]
pub async fn test_execute_ingest() {
    let test_server = FlightSqlServiceImpl::new();
    let fixture = TestFixture::new(test_server.service()).await;
    let channel = fixture.channel().await;
    let mut flight_sql_client = FlightSqlServiceClient::new(channel);
    let cmd = make_ingest_command();
    let expected_rows = 10;
    let batches = vec![
        make_primitive_batch(5),
        make_primitive_batch(3),
        make_primitive_batch(2),
    ];
    let actual_rows = flight_sql_client
        .execute_ingest(cmd, futures::stream::iter(batches.clone()).map(Ok))
        .await
        .expect("ingest should succeed");
    assert_eq!(actual_rows, expected_rows);
    // make sure the batches made it through to the server
    let ingested_batches = test_server.ingested_batches.lock().await.clone();
    assert_eq!(ingested_batches, batches);
}

#[tokio::test]
pub async fn test_execute_ingest_error() {
    let test_server = FlightSqlServiceImpl::new();
    let fixture = TestFixture::new(test_server.service()).await;
    let channel = fixture.channel().await;
    let mut flight_sql_client = FlightSqlServiceClient::new(channel);
    let cmd = make_ingest_command();
    // send an error from the client
    let batches = vec![
        Ok(make_primitive_batch(5)),
        Err(FlightError::NotYetImplemented(
            "Client error message".to_string(),
        )),
    ];
    // make sure the client returns the error from the client
    let err = flight_sql_client
        .execute_ingest(cmd, futures::stream::iter(batches))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "External error: Not yet implemented: Client error message"
    );
}

#[tokio::test]
pub async fn test_do_put_empty_stream() {
    // Test for https://github.com/apache/arrow-rs/issues/7329

    let test_server = FlightSqlServiceImpl::new();
    let fixture = TestFixture::new(test_server.service()).await;
    let channel = fixture.channel().await;
    let mut flight_sql_client = FlightSqlServiceClient::new(channel);
    let cmd = make_ingest_command();

    // Create an empty request stream
    let input_data = futures::stream::iter(vec![]);
    let flight_descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let flight_data_encoder = FlightDataEncoderBuilder::default()
        .with_flight_descriptor(Some(flight_descriptor))
        .build(input_data);
    let flight_data: Vec<FlightData> = Box::pin(flight_data_encoder).try_collect().await.unwrap();
    let request_stream = futures::stream::iter(flight_data);

    // Execute a `do_put` and verify that the server error contains the expected message
    let err = flight_sql_client.do_put(request_stream).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("Unhandled Error: Command is missing."),
    );
}

#[tokio::test]
pub async fn test_do_put_first_element_err() {
    // Test for https://github.com/apache/arrow-rs/issues/7329

    let test_server = FlightSqlServiceImpl::new();
    let fixture = TestFixture::new(test_server.service()).await;
    let channel = fixture.channel().await;
    let mut flight_sql_client = FlightSqlServiceClient::new(channel);
    let cmd = make_ingest_command();

    let (sender, _receiver) = futures::channel::oneshot::channel();

    // Create a fallible request stream such that the 1st element is a FlightError
    let input_data = futures::stream::iter(vec![
        Err(FlightError::NotYetImplemented("random error".to_string())),
        Ok(make_primitive_batch(5)),
    ]);
    let flight_descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let flight_data_encoder = FlightDataEncoderBuilder::default()
        .with_flight_descriptor(Some(flight_descriptor))
        .build(input_data);
    let flight_data: FallibleRequestStream<FlightData, FlightError> =
        FallibleRequestStream::new(sender, Box::pin(flight_data_encoder));
    let request_stream = flight_data.into_streaming_request();

    // Execute a `do_put` and verify that the server error contains the expected message
    let err = flight_sql_client.do_put(request_stream).await.unwrap_err();

    assert!(
        err.to_string()
            .contains("Unhandled Error: Command is missing."),
    );
}

#[tokio::test]
pub async fn test_do_put_missing_flight_descriptor() {
    // Test for https://github.com/apache/arrow-rs/issues/7329

    let test_server = FlightSqlServiceImpl::new();
    let fixture = TestFixture::new(test_server.service()).await;
    let channel = fixture.channel().await;
    let mut flight_sql_client = FlightSqlServiceClient::new(channel);

    // Create a request stream such that the flight descriptor is missing
    let stream = futures::stream::iter(vec![Ok(make_primitive_batch(5))]);
    let flight_data_encoder = FlightDataEncoderBuilder::default()
        .with_flight_descriptor(None)
        .build(stream);
    let flight_data: Vec<FlightData> = Box::pin(flight_data_encoder).try_collect().await.unwrap();
    let request_stream = futures::stream::iter(flight_data);

    // Execute a `do_put` and verify that the server error contains the expected message
    let err = flight_sql_client.do_put(request_stream).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("Unhandled Error: Flight descriptor is missing."),
    );
}

fn make_ingest_command() -> CommandStatementIngest {
    CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions {
            if_not_exist: TableNotExistOption::Create.into(),
            if_exists: TableExistsOption::Fail.into(),
        }),
        table: String::from("test"),
        schema: None,
        catalog: None,
        temporary: true,
        transaction_id: None,
        options: HashMap::default(),
    }
}

#[derive(Clone)]
pub struct FlightSqlServiceImpl {
    transactions: Arc<Mutex<HashSet<String>>>,
    ingested_batches: Arc<Mutex<Vec<RecordBatch>>>,
}

impl FlightSqlServiceImpl {
    pub fn new() -> Self {
        Self {
            transactions: Arc::new(Mutex::new(HashSet::new())),
            ingested_batches: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Return an [`FlightServiceServer`] that can be used with a
    /// [`Server`](tonic::transport::Server)
    pub fn service(&self) -> FlightServiceServer<Self> {
        // wrap up tonic goop
        FlightServiceServer::new(self.clone())
    }
}

impl Default for FlightSqlServiceImpl {
    fn default() -> Self {
        Self::new()
    }
}

#[tonic::async_trait]
impl FlightSqlService for FlightSqlServiceImpl {
    type FlightService = FlightSqlServiceImpl;

    async fn do_action_cancel_flight_info(
        &self,
        query: CancelFlightInfoRequest,
        request: &Request<Action>,
    ) -> Result<Option<CancelFlightInfoResult>, Status> {
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer test-token"
        );
        assert_eq!(
            query.info.unwrap().endpoint[0].ticket,
            Some(Ticket::new("original"))
        );
        Ok(Some(CancelFlightInfoResult::new(CancelStatus::Cancelled)))
    }

    async fn do_action_renew_flight_endpoint(
        &self,
        query: RenewFlightEndpointRequest,
        request: &Request<Action>,
    ) -> Result<Option<FlightEndpoint>, Status> {
        assert_eq!(
            request.metadata().get("x-test-header").unwrap(),
            "test-value"
        );
        let endpoint = query
            .endpoint
            .ok_or_else(|| Status::invalid_argument("missing endpoint"))?;
        Ok(Some(endpoint.with_expiration_time(
            prost_types::Timestamp {
                seconds: 42,
                nanos: 0,
            },
        )))
    }

    async fn do_action_begin_transaction(
        &self,
        _query: ActionBeginTransactionRequest,
        _request: Request<Action>,
    ) -> Result<ActionBeginTransactionResult, Status> {
        let transaction_id = Uuid::new_v4().to_string();
        self.transactions
            .lock()
            .await
            .insert(transaction_id.clone());
        Ok(ActionBeginTransactionResult {
            transaction_id: transaction_id.as_bytes().to_vec().into(),
        })
    }

    async fn do_action_end_transaction(
        &self,
        query: ActionEndTransactionRequest,
        _request: Request<Action>,
    ) -> Result<(), Status> {
        let transaction_id = String::from_utf8(query.transaction_id.to_vec())
            .map_err(|_| Status::invalid_argument("Invalid transaction id"))?;
        if !self.transactions.lock().await.remove(&transaction_id) {
            return Err(Status::invalid_argument("Transaction id not found"));
        }
        Ok(())
    }

    async fn do_put_statement_ingest(
        &self,
        _ticket: CommandStatementIngest,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
            request.into_inner().map_err(|e| e.into()),
        )
        .try_collect()
        .await?;
        let affected_rows = batches.iter().map(|batch| batch.num_rows() as i64).sum();
        *self.ingested_batches.lock().await.as_mut() = batches;
        Ok(affected_rows)
    }
}
