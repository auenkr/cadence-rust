//! Share tonic's client transport future across unary protobuf message types.

use std::any::Any;

use prost::Message;
use tonic::body::BoxBody;
use tonic::client::{Grpc, GrpcService};
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder, ProstCodec};
use tonic::codegen::{http::uri::PathAndQuery, Body, Bytes, StdError};
use tonic::{Request, Response, Status};

trait EncodeMessage: Send + Sync {
    fn encode(self: Box<Self>, buf: &mut EncodeBuf<'_>) -> Result<(), Status>;
}

impl<T: Message + 'static> EncodeMessage for T {
    fn encode(self: Box<Self>, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
        ProstCodec::<T, ()>::raw_encoder(Default::default()).encode(*self, buf)
    }
}

type WireRequest = Box<dyn EncodeMessage>;
type WireResponse = Box<dyn Any + Send + Sync>;
type DecodeMessage = fn(&mut DecodeBuf<'_>) -> Result<Option<WireResponse>, Status>;

struct SharedEncoder;

impl Encoder for SharedEncoder {
    type Item = WireRequest;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
        item.encode(buf)
    }
}

#[derive(Clone, Copy)]
struct SharedCodec(DecodeMessage);

impl Codec for SharedCodec {
    type Encode = WireRequest;
    type Decode = WireResponse;
    type Encoder = SharedEncoder;
    type Decoder = Self;

    fn encoder(&mut self) -> SharedEncoder {
        SharedEncoder
    }

    fn decoder(&mut self) -> Self {
        *self
    }
}

impl Decoder for SharedCodec {
    type Item = WireResponse;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        (self.0)(buf)
    }
}

fn decode<T: Message + Default + 'static>(
    buf: &mut DecodeBuf<'_>,
) -> Result<Option<WireResponse>, Status> {
    Ok(ProstCodec::<(), T>::raw_decoder(Default::default())
        .decode(buf)?
        .map(|message| Box::new(message) as WireResponse))
}

pub(crate) async fn call<T, Req, Res>(
    grpc: &mut Grpc<T>,
    request: Request<Req>,
    path: PathAndQuery,
) -> Result<Response<Res>, Status>
where
    T: GrpcService<BoxBody>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
    Req: Message + 'static,
    Res: Message + Default + 'static,
{
    let request = request.map(|message| Box::new(message) as WireRequest);
    let response = call_transport(grpc, request, path, SharedCodec(decode::<Res>)).await?;
    let (metadata, message, extensions) = response.into_parts();
    let message = message
        .downcast::<Res>()
        .map_err(|_| Status::internal("unexpected protobuf response type"))?;
    Ok(Response::from_parts(metadata, *message, extensions))
}

#[inline(never)]
async fn call_transport<T>(
    grpc: &mut Grpc<T>,
    request: Request<WireRequest>,
    path: PathAndQuery,
    codec: SharedCodec,
) -> Result<Response<WireResponse>, Status>
where
    T: GrpcService<BoxBody>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    grpc.unary(request, path, codec).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{
        meta_api_client::MetaApiClient,
        meta_api_server::{MetaApi, MetaApiServer},
        HealthRequest, HealthResponse,
    };
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::{Endpoint, Server};

    struct Peer;

    #[tonic::async_trait]
    impl MetaApi for Peer {
        async fn health(
            &self,
            request: Request<HealthRequest>,
        ) -> Result<Response<HealthResponse>, Status> {
            if request.metadata().contains_key("test-error") {
                return Err(Status::with_details(
                    tonic::Code::Unavailable,
                    "peer unavailable",
                    Bytes::from_static(b"details"),
                ));
            }
            let message = request
                .metadata()
                .get("test-message")
                .ok_or_else(|| Status::invalid_argument("expected request metadata"))?
                .to_str()
                .map_err(|_| Status::invalid_argument("invalid request metadata"))?
                .repeat(32);
            let mut response = Response::new(HealthResponse { ok: true, message });
            response
                .metadata_mut()
                .insert("test-response", "received".parse().unwrap());
            Ok(response)
        }
    }

    #[tokio::test]
    async fn generated_shared_transport_matches_standard_unary() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(
            Server::builder()
                .add_service(MetaApiServer::new(Peer))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = shutdown.await;
                }),
        );
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();

        let path = PathAndQuery::from_static("/uber.cadence.api.v1.MetaAPI/Health");
        for (limit, error) in [(1024, false), (8, false), (1024, true)] {
            let request = || {
                let mut request = Request::new(HealthRequest {});
                request
                    .metadata_mut()
                    .insert("test-message", "cadence".parse().unwrap());
                if error {
                    request
                        .metadata_mut()
                        .insert("test-error", "true".parse().unwrap());
                }
                request
            };
            let mut stock = Grpc::new(channel.clone()).max_decoding_message_size(limit);
            stock.ready().await.unwrap();
            let expected: Result<Response<HealthResponse>, _> = stock
                .unary(request(), path.clone(), ProstCodec::default())
                .await;
            let actual = MetaApiClient::new(channel.clone())
                .max_decoding_message_size(limit)
                .health(request())
                .await;
            if error || limit == 8 {
                let actual = actual.unwrap_err();
                let expected = expected.unwrap_err();
                assert_eq!(actual.code(), expected.code());
                assert_eq!(actual.message(), expected.message());
                assert_eq!(actual.details(), expected.details());
            } else {
                let actual = actual.unwrap();
                let expected = expected.unwrap();
                assert_eq!(actual.get_ref(), expected.get_ref());
                assert_eq!(
                    actual.metadata().get("test-response"),
                    expected.metadata().get("test-response")
                );
            }
        }

        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }
}
