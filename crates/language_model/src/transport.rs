//! Chat uses a single streaming POST. Never redirect private prompts or
//! silently replay a request outside the caller's model budget.
use futures_util::TryStreamExt;
use rig::http_client::{
    Bytes, Error, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};

#[derive(Clone)]
pub struct Transport(reqwest::Client);

impl Transport {
    pub fn new() -> reqwest::Result<Self> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map(Self)
    }
}

impl HttpClientExt for Transport {
    fn send(
        &self,
        _: Request<Bytes>,
    ) -> impl Future<Output = Result<Response<LazyBody>, Error>> + Send + 'static {
        std::future::ready(Err(Error::permanent("expected streaming chat")))
    }

    fn send_multipart(
        &self,
        _: Request<MultipartForm>,
    ) -> impl Future<Output = Result<Response<LazyBody>, Error>> + Send + 'static {
        std::future::ready(Err(Error::permanent("multipart disabled")))
    }

    async fn send_streaming(&self, req: Request<Bytes>) -> Result<StreamingResponse, Error> {
        let (parts, body) = req.into_parts();
        let response = self
            .0
            .request(parts.method, parts.uri.to_string())
            .headers(parts.headers)
            .body(body)
            .send()
            .await
            .map_err(Error::permanent)?;
        let status = response.status();
        let headers = response.headers().clone();
        if !status.is_success() {
            return Err(Error::non_success_with_details(
                status,
                headers,
                String::new(),
            ));
        }
        let mut result =
            StreamingResponse::new(Box::pin(response.bytes_stream().map_err(Error::permanent)));
        *result.status_mut() = status;
        *result.headers_mut() = headers;
        Ok(result)
    }
}
