//! What a redirect response asks for, and whether `Http` allows it. The rules are documented at
//! `Http.SendOptions`; `http.rs` counts the redirects and sends the requests.
use crate::http::Failure;
use crate::http_pool::HyperRequest;
use crate::http_url::{ParseErr, Scheme, Url};
use http_body_util::Full;
use hyper::header::{HeaderMap, HeaderValue, AUTHORIZATION, COOKIE, LOCATION, PROXY_AUTHORIZATION};
use hyper::{Method, StatusCode};

/// Where a response redirects to, if it is a redirect. One without `Location` is not.
pub(crate) fn location(
    status: StatusCode,
    headers: &HeaderMap,
) -> Result<Option<HeaderValue>, Failure> {
    if !matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
        return Ok(None);
    }
    let mut locations = headers.get_all(LOCATION).iter();
    match (locations.next(), locations.next()) {
        (Some(_), Some(_)) => Err(Failure::AmbiguousRedirectLocation),
        (location, _) => Ok(location.cloned()),
    }
}

/// Turn `request`, which was answered with `status` and `location`, into the next one to send.
pub(crate) fn follow(
    request: &mut HyperRequest,
    status: StatusCode,
    location: &HeaderValue,
) -> Result<(), Failure> {
    let bytes = location.as_bytes();
    let location = std::str::from_utf8(bytes).map_err(|error| {
        Failure::InvalidRedirectUrl(ParseErr::InvalidCharacter(bytes[error.valid_up_to()]))
    })?;
    let from = Url::parse(&request.uri().to_string()).map_err(Failure::InvalidRedirectUrl)?;
    let to = from
        .redirect(location)
        .map_err(Failure::InvalidRedirectUrl)?;
    if from.scheme == Scheme::Https && to.scheme == Scheme::Http {
        return Err(Failure::InsecureRedirect);
    }

    let becomes_get = match status.as_u16() {
        301 | 302 => request.method() == Method::POST,
        303 => request.method() != Method::HEAD,
        _ => false,
    };
    if becomes_get {
        *request.method_mut() = Method::GET;
        *request.body_mut() = Full::default();
    }
    let cross_origin = !from.same_origin(&to);
    // Rebuilt rather than removed from, which would reorder what is left.
    let mut headers = HeaderMap::new();
    for (name, value) in request.headers() {
        let secret = [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION].contains(name);
        let describes_body =
            name.as_str().starts_with("content-") || matches!(name.as_str(), "digest" | "expect");
        if !(cross_origin && secret || becomes_get && describes_body) {
            headers
                .try_append(name, value.clone())
                .map_err(|error| Failure::Other(error.to_string()))?;
        }
    }
    *request.headers_mut() = headers;
    *request.uri_mut() = to
        .to_string()
        .parse()
        .map_err(|error: hyper::http::uri::InvalidUri| Failure::Other(error.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_redirect_keeps_as_many_headers_as_the_request_had() {
        let mut request = hyper::Request::get("http://h.example/")
            .body(Full::default())
            .unwrap();
        for number in 0..30_000 {
            let value = HeaderValue::from(number);
            request.headers_mut().append("x-many", value);
        }
        let location = HeaderValue::from_static("/next");
        follow(&mut request, StatusCode::FOUND, &location).unwrap();
        assert_eq!(request.uri(), "http://h.example/next");
        assert_eq!(request.headers().len(), 30_000);
    }
}
