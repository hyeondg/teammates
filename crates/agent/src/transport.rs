//! Each attempt uses a single streaming POST. Never redirect private prompts or
//! silently replay a request outside the caller's model budget.
use futures_util::TryStreamExt;
use rig::http_client::{Error, HttpClientExt, Request, RequestBody, Response, ResponseBody};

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
        req: Request<RequestBody>,
    ) -> impl Future<Output = Result<Response<ResponseBody>, Error>> + Send + 'static {
        let client = self.0.clone();
        async move {
            let (parts, body) = req.into_parts();
            let RequestBody::Bytes(body) = body else {
                return Err(Error::permanent("multipart disabled"));
            };
            if parts.method != reqwest::Method::POST {
                return Err(Error::permanent("expected completion POST"));
            }
            let response = client
                .post(parts.uri.to_string())
                .headers(parts.headers)
                .body(body)
                .send()
                .await
                .map_err(Error::transient)?;
            let status = response.status();
            let headers = response.headers().clone();
            // Rig classifies HTTP status codes. Never expose a rejected prompt
            // echoed in an upstream error body to diagnostics or persistence.
            let body = if status.is_success() {
                ResponseBody::stream(response.bytes_stream().map_err(Error::transient))
            } else {
                ResponseBody::Empty
            };
            let mut result = Response::new(body);
            *result.status_mut() = status;
            *result.headers_mut() = headers;
            Ok(result)
        }
    }
}
