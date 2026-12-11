//! Share tonic's client transport future across unary protobuf message types.

use std::any::Any;

use prost::Message;
use tonic::body::BoxBody;
use tonic::client::{Grpc, GrpcService};
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder, ProstCodec};
use tonic::codegen::{http::uri::PathAndQuery, Body, Bytes, StdError};
use tonic::{Request, Response, Status};

trait EncodeMessage: Send {
    fn encode(self: Box<Self>, buf: &mut EncodeBuf<'_>) -> Result<(), Status>;
}

impl<T: Message + 'static> EncodeMessage for T {
    fn encode(self: Box<Self>, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
        ProstCodec::<T, ()>::raw_encoder(Default::default()).encode(*self, buf)
    }
}

type WireRequest = Box<dyn EncodeMessage>;
type WireResponse = Box<dyn Any + Send>;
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
