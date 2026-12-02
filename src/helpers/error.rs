//! Errors of the TradeLocker SDK.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

use tonic::{Code, Status};

/// A result whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Anything that can go wrong.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Error {
    /// The service refused the call, or it could not be reached.
    Api(ApiException),
    /// A trading call lost its answer. The trade may or may not have happened.
    TradeOutcomeUnknown(TradeOutcomeUnknown),
    /// A wrong argument, or a number that cannot be read. When it is an argument, nothing was sent.
    InvalidArgument(String),
    /// The account object was closed. Nothing was sent.
    Closed,
    /// The call was made outside a tokio runtime. Nothing was sent.
    NoRuntime,
}

impl Error {
    /// A stable code: the reason of the service such as `TERMINAL_INSTANCE_NOT_FOUND`, or the name of the gRPC status when there is
    /// no reason, or `TRADE_OUTCOME_UNKNOWN`, `INVALID_ARGUMENT`, `CLOSED`, `NO_RUNTIME`.
    pub fn code(&self) -> &str {
        match self {
            Error::Api(e) => &e.code,
            Error::TradeOutcomeUnknown(_) => TradeOutcomeUnknown::CODE,
            Error::InvalidArgument(_) => "INVALID_ARGUMENT",
            Error::Closed => "CLOSED",
            Error::NoRuntime => "NO_RUNTIME",
        }
    }

    /// The gRPC status, when the error came from a call.
    pub fn status_code(&self) -> Option<Code> {
        match self {
            Error::Api(e) => Some(e.status_code),
            Error::TradeOutcomeUnknown(e) => Some(e.status_code),
            _ => None,
        }
    }

    /// The request id of the trade this error is about.
    pub fn client_request_id(&self) -> Option<&str> {
        match self {
            Error::Api(e) => e.client_request_id.as_deref(),
            Error::TradeOutcomeUnknown(e) => Some(&e.client_request_id),
            _ => None,
        }
    }

    /// The connection this error is about: the one a trade was sent on, or the id a Connect tried.
    pub fn connection_id(&self) -> Option<&str> {
        match self {
            Error::Api(e) => e.connection_id.as_deref(),
            Error::TradeOutcomeUnknown(e) => Some(&e.connection_id),
            _ => None,
        }
    }

    /// Names the connection an error belongs to.
    pub(crate) fn at(mut self, connection_id: &str) -> Self {
        if let Error::Api(e) = &mut self {
            e.connection_id = Some(connection_id.to_string());
        }
        self
    }

    /// Names the trade an error belongs to.
    pub(crate) fn about(mut self, client_request_id: &str) -> Self {
        if let Error::Api(e) = &mut self {
            e.client_request_id = Some(client_request_id.to_string());
        }
        self
    }

    /// True when asking again later can help: the service is away, slow, or busy, or something on the way answered instead of it.
    pub(crate) fn is_passing(&self) -> bool {
        let made_up = matches!(self, Error::Api(e) if !e.definite);
        made_up
            || matches!(
                self.status_code(),
                Some(Code::Unavailable | Code::DeadlineExceeded)
            )
            || matches!(self.code(), "RATE_LIMITED" | "AUTHORITY_BUSY")
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Api(e) => e.fmt(f),
            Error::TradeOutcomeUnknown(e) => e.fmt(f),
            Error::InvalidArgument(text) => f.write_str(text),
            Error::Closed => f.write_str("this account object is closed"),
            Error::NoRuntime => f.write_str("call this inside a tokio runtime"),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Error::TradeOutcomeUnknown(e) => e.source(),
            _ => None,
        }
    }
}

impl From<ApiException> for Error {
    fn from(e: ApiException) -> Self {
        Error::Api(e)
    }
}

impl From<TradeOutcomeUnknown> for Error {
    fn from(e: TradeOutcomeUnknown) -> Self {
        Error::TradeOutcomeUnknown(e)
    }
}

/// The service refused the call, or it could not be reached.
#[derive(Clone)]
#[non_exhaustive]
pub struct ApiException {
    /// A stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`, or the name of the gRPC status when there is no reason.
    pub code: String,
    /// The gRPC status.
    pub status_code: Code,
    /// The text of the service.
    pub message: String,
    /// The request id, when a trading call failed.
    pub client_request_id: Option<String>,
    /// The connection id a failed Connect tried, or the one a failed trading call was for. Keep it private.
    pub connection_id: Option<String>,
    /// The service or this SDK said so, not the network.
    pub(crate) definite: bool,
}

impl fmt::Debug for ApiException {
    /// Without the connection id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiException")
            .field("code", &self.code)
            .field("status_code", &self.status_code)
            .field("message", &self.message)
            .field("client_request_id", &self.client_request_id)
            .finish_non_exhaustive()
    }
}

impl ApiException {
    pub(crate) fn new(
        code: impl Into<String>,
        message: impl Into<String>,
        status_code: Code,
    ) -> Self {
        ApiException {
            code: code.into(),
            message: message.into(),
            status_code,
            client_request_id: None,
            connection_id: None,
            definite: true,
        }
    }

    pub(crate) fn from_status(status: &Status) -> Self {
        let code = reason_of(status.message()).unwrap_or_else(|| status_name(status.code()));
        ApiException {
            definite: is_refusal(status),
            ..ApiException::new(code, status.message(), status.code())
        }
    }
}

impl fmt::Display for ApiException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.message.is_empty() {
            &self.code
        } else {
            &self.message
        })
    }
}

impl StdError for ApiException {}

/// A trading call lost its answer. The trade may or may not have happened. It was NOT sent again.
///
/// Ask [`TradeLockerService::resolve_outcome`](crate::TradeLockerService::resolve_outcome) and check the open positions before doing anything else.
#[derive(Clone)]
#[non_exhaustive]
pub struct TradeOutcomeUnknown {
    /// The trading call, for example `OrderSend`.
    pub operation: String,
    /// The request id that went with it.
    pub client_request_id: String,
    /// The connection it was sent on. Only this connection knows the trade.
    pub connection_id: String,
    /// The gRPC status.
    pub status_code: Code,
    /// What went wrong, when there is more to say.
    pub cause: Option<Arc<dyn StdError + Send + Sync>>,
}

impl fmt::Debug for TradeOutcomeUnknown {
    /// The connection id is shortened.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TradeOutcomeUnknown")
            .field("operation", &self.operation)
            .field("client_request_id", &self.client_request_id)
            .field("connection_id", &masked(&self.connection_id))
            .field("status_code", &self.status_code)
            .field("cause", &self.cause)
            .finish()
    }
}

/// The start of a secret, enough to tell two of them apart.
pub(crate) fn masked(secret: &str) -> String {
    let start: String = secret.chars().take(4).collect();
    match secret.chars().count() {
        0 => String::new(),
        n if n < 12 => "...".to_string(),
        _ => format!("{start}..."),
    }
}

impl TradeOutcomeUnknown {
    /// The code of this error.
    pub const CODE: &'static str = "TRADE_OUTCOME_UNKNOWN";

    /// Names a trade you sent before, for example one you stored before the program stopped.
    pub fn new(
        operation: impl Into<String>,
        client_request_id: impl Into<String>,
        connection_id: impl Into<String>,
    ) -> Self {
        TradeOutcomeUnknown {
            operation: operation.into(),
            client_request_id: client_request_id.into(),
            connection_id: connection_id.into(),
            status_code: Code::Unknown,
            cause: None,
        }
    }
}

impl fmt::Display for TradeOutcomeUnknown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {} {} lost its answer ({}); it may or may not have been executed and was not sent again.",
            Self::CODE,
            self.operation,
            self.client_request_id,
            status_name(self.status_code)
        )
    }
}

impl StdError for TradeOutcomeUnknown {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.cause
            .as_ref()
            .map(|e| &**e as &(dyn StdError + 'static))
    }
}

/// The answer did not come from the gRPC service, for example an error page or a redirect of a proxy.
#[derive(Debug)]
pub(crate) struct NotGrpc {
    pub(crate) http_status: u16,
}

impl fmt::Display for NotGrpc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "HTTP_{}: the answer did not come from the gRPC service",
            self.http_status
        )
    }
}

impl StdError for NotGrpc {}

/// True when the server really refused a trade. Anything else leaves the outcome open.
pub(crate) fn is_refusal(status: &Status) -> bool {
    // A status with a source was made on this side: the connection broke or a proxy answered. The service did not answer.
    status.source().is_none()
        && matches!(
            status.code(),
            Code::InvalidArgument
                | Code::NotFound
                | Code::AlreadyExists
                | Code::PermissionDenied
                | Code::ResourceExhausted
                | Code::FailedPrecondition
                | Code::Unimplemented
                | Code::Unauthenticated
        )
}

/// True when a stream that ended with this status is to be opened again.
pub(crate) fn is_worth_resubscribing(status: &Status) -> bool {
    if status.source().is_some() && reason_of(status.message()).is_none() {
        return true; // the connection broke
    }
    match status.code() {
        Code::Unavailable | Code::ResourceExhausted => true,
        Code::Internal | Code::Unknown | Code::Cancelled => reason_of(status.message()).is_none(),
        _ => matches!(
            reason_of(status.message()),
            Some(
                "RATE_LIMITED"
                    | "AUTHORITY_BUSY"
                    | "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE"
                    | "ACCOUNT_RESYNCHRONIZATION_REQUIRED"
            )
        ),
    }
}

/// Gives a broken connection the status that other gRPC libraries give it. tonic calls most of these UNKNOWN, and its choice
/// depends on which of its features are on.
pub(crate) fn normalise(status: Status) -> Status {
    let mut next = status.source();
    let mut code = None;
    let mut text = None;
    while let Some(error) = next {
        if let Some(e) = error.downcast_ref::<NotGrpc>() {
            code = Some(match e.http_status {
                429 | 502 | 503 | 504 => Code::Unavailable,
                401 => Code::Unauthenticated,
                403 => Code::PermissionDenied,
                404 => Code::Unimplemented,
                _ => Code::Unknown,
            });
            text = Some(e.to_string());
            break;
        }
        if let Some(e) = error.downcast_ref::<h2::Error>() {
            code = Some(match e.reason() {
                _ if e.is_io() || e.is_go_away() => Code::Unavailable,
                Some(h2::Reason::REFUSED_STREAM) => Code::Unavailable,
                Some(h2::Reason::CANCEL) => Code::Cancelled,
                Some(h2::Reason::ENHANCE_YOUR_CALM) => Code::ResourceExhausted,
                Some(h2::Reason::INADEQUATE_SECURITY) => Code::PermissionDenied,
                _ => Code::Internal,
            });
            break;
        }
        if error.is::<std::io::Error>() {
            code = Some(Code::Unavailable);
            break;
        }
        if let Some(e) = error.downcast_ref::<hyper::Error>() {
            if e.is_canceled() || e.is_closed() || e.is_timeout() {
                code = Some(Code::Unavailable); // the connection ended before the request was on its way, or it is dead
            }
        }
        next = error.source();
    }
    match code {
        Some(code) if code != status.code() || text.is_some() => {
            let text = text.unwrap_or_else(|| status.message().to_string());
            let mut changed = Status::new(code, text);
            changed.set_source(Arc::new(status));
            changed
        }
        _ => status,
    }
}

/// The REASON of a detail: `REASON: text`, or the whole detail when it is one token.
fn reason_of(detail: &str) -> Option<&str> {
    let reason = detail.split_once(':').map_or(detail, |(reason, _)| reason);
    let fits = reason.len() >= 3
        && reason
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    fits.then_some(reason)
}

fn status_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn made(source: impl StdError + Send + Sync + 'static) -> Status {
        let mut s = Status::unknown("x");
        s.set_source(Arc::new(source));
        normalise(s)
    }

    fn reset(reason: h2::Reason) -> Status {
        made(h2::Error::from(reason))
    }

    #[test]
    fn a_reason_is_read_from_the_detail() {
        for (detail, reason) in [
            ("GRANT_NOT_FOUND: sign in again", "GRANT_NOT_FOUND"),
            ("REAUTHENTICATION_REQUIRED", "REAUTHENTICATION_REQUIRED"),
            ("RATE_LIMITED", "RATE_LIMITED"),
            ("HTTP_401", "HTTP_401"),
        ] {
            assert_eq!(reason_of(detail), Some(reason));
        }
        for none in [
            "",
            "plain text",
            "Mixed: x",
            "AB: x",
            "AB",
            "TWO WORDS",
            ": x",
        ] {
            assert_eq!(reason_of(none), None, "{none}");
        }
        assert_eq!(
            ApiException::from_status(&Status::not_found("gone")).code,
            "NOT_FOUND"
        );
    }

    #[test]
    fn a_broken_connection_gets_the_usual_status() {
        assert_eq!(reset(h2::Reason::REFUSED_STREAM).code(), Code::Unavailable);
        assert_eq!(reset(h2::Reason::CANCEL).code(), Code::Cancelled);
        assert_eq!(reset(h2::Reason::PROTOCOL_ERROR).code(), Code::Internal);
        assert_eq!(
            made(std::io::Error::other("gone")).code(),
            Code::Unavailable
        );
        for (http_status, code) in [
            (307, Code::Unknown),
            (401, Code::Unauthenticated),
            (404, Code::Unimplemented),
            (502, Code::Unavailable),
        ] {
            let status = made(NotGrpc { http_status });
            assert_eq!(status.code(), code);
            let name = format!("HTTP_{http_status}");
            assert_eq!(ApiException::from_status(&status).code, name);
        }
        assert_eq!(
            normalise(Status::unknown("from the service")).code(),
            Code::Unknown
        );
    }

    #[test]
    fn only_an_answer_of_the_service_is_a_refusal() {
        for code in [
            Code::PermissionDenied,
            Code::ResourceExhausted,
            Code::FailedPrecondition,
            Code::InvalidArgument,
            Code::NotFound,
        ] {
            assert!(is_refusal(&Status::new(code, "REASON: text")), "{code:?}");
        }
        for code in [
            Code::Unavailable,
            Code::DeadlineExceeded,
            Code::Unknown,
            Code::Internal,
            Code::Cancelled,
            Code::OutOfRange,
            Code::DataLoss,
            Code::Aborted,
        ] {
            assert!(!is_refusal(&Status::new(code, "REASON: text")), "{code:?}");
        }
        for reason in 0..14 {
            assert!(!is_refusal(&reset(h2::Reason::from(reason))), "{reason}");
        }
        for http_status in [307, 401, 403, 404, 429] {
            assert!(!is_refusal(&made(NotGrpc { http_status })));
        }
    }

    #[test]
    fn a_stream_is_opened_again_for_passing_problems_only() {
        for (code, detail) in [
            (Code::Unavailable, "SERVICE_STARTING: wait"),
            (
                Code::ResourceExhausted,
                "Trade consumer is too slow; resynchronize.",
            ),
            (Code::ResourceExhausted, "AUTHORITY_BUSY: wait"),
            (Code::FailedPrecondition, "RATE_LIMITED"),
            (
                Code::FailedPrecondition,
                "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE",
            ),
            (
                Code::FailedPrecondition,
                "ACCOUNT_RESYNCHRONIZATION_REQUIRED",
            ),
            (Code::Internal, "stream was reset"),
            (Code::Unknown, ""),
            (Code::Cancelled, "Request cancelled; query GetCommand."),
        ] {
            assert!(
                is_worth_resubscribing(&Status::new(code, detail)),
                "{code:?} {detail}"
            );
        }
        for (code, detail) in [
            (Code::NotFound, "TERMINAL_INSTANCE_NOT_FOUND: gone"),
            (Code::PermissionDenied, "INSUFFICIENT_FUNDS: top up"),
            (Code::FailedPrecondition, "REAUTHENTICATION_REQUIRED"),
            (Code::FailedPrecondition, "plain text"),
            (Code::Unauthenticated, ""),
            (Code::DeadlineExceeded, ""),
            (Code::Internal, "SOME_REASON: text"),
            (Code::Cancelled, "SOME_REASON"),
        ] {
            assert!(
                !is_worth_resubscribing(&Status::new(code, detail)),
                "{code:?} {detail}"
            );
        }
        assert!(is_worth_resubscribing(&reset(
            h2::Reason::INADEQUATE_SECURITY
        )));
        let page = |http_status| is_worth_resubscribing(&made(NotGrpc { http_status }));
        assert!(page(502) && !page(307) && !page(403));
    }
}
