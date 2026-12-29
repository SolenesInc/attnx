//! Both APIs can refuse a request before the stream, or in it. OpenCode speaks both APIs and
//! adds its own errors. A refusal says who answered, not whose API they spoke.

use chrono::DateTime;
use serde::Deserialize;
use serde_json::Value;

use crate::{CallError, HttpResponse, Remedy, Reset};

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Service {
    OpenAi,
    ChatGpt,
    Anthropic,
    OpenCode,
}

impl Service {
    pub fn name(self) -> &'static str {
        match self {
            Self::OpenAi | Self::ChatGpt => "OpenAI",
            Self::Anthropic => "Anthropic",
            Self::OpenCode => "OpenCode",
        }
    }

    pub async fn refused(self, mut response: HttpResponse) -> CallError {
        let body = response.whole_body().await;
        let report: Report = serde_json::from_slice(&body).unwrap_or_default();
        let status = response.status;
        let can_pass = match response.header("x-should-retry") {
            Some("true") => true,
            Some("false") => false,
            _ => matches!(status, 408 | 409 | 429 | 500..),
        };
        let wait = response.retry_after();
        let otherwise = match status {
            401 if self == Self::ChatGpt => Remedy::SignIn,
            401 => Remedy::KeyRefused,
            402 => Remedy::NoCredit,
            403 | 404 => Remedy::NotOffered,
            429 if can_pass => Remedy::RateLimit(wait),
            429 => Remedy::Limit((wait > 0).then_some(Reset::After(wait))),
            _ if can_pass => Remedy::Wait(wait),
            _ => Remedy::None,
        };
        let fallback = format!("the request was refused with status {status}");
        report.error(self, &fallback, otherwise, wait)
    }
}

/// Responses can put the fields of the error at the top level, and the ChatGPT plan sometimes
/// sends only `detail`. OpenCode sends `metadata` either beside or inside `error`.
#[derive(Default, Deserialize)]
pub(crate) struct Report {
    error: Option<Reported>,
    #[serde(flatten)]
    flat: Reported,
}

#[derive(Default, Deserialize)]
struct Reported {
    code: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(alias = "detail")]
    message: Option<String>,
    details: Option<Value>,
    metadata: Option<Value>,
    /// ChatGPT reports seconds since 1970.
    resets_at: Option<u64>,
    resets_in_seconds: Option<u64>,
}

const PLAN_USED_UP: &str = "subscription_sharing_usage_limit_exceeded";

impl Report {
    pub fn in_stream(self, service: Service) -> CallError {
        self.error(service, "the answer failed", Remedy::Wait(0), 0)
    }

    fn error(self, service: Service, fallback: &str, otherwise: Remedy, wait: u64) -> CallError {
        let reported = self.error.as_ref().unwrap_or(&self.flat);
        let message = reported.message.as_deref().unwrap_or(fallback);
        let mut description = format!("{}: {message}", service.name());
        if let Some(code) = reported.code.as_ref().or(reported.kind.as_ref()) {
            description += &format!(" ({code})");
            if code == PLAN_USED_UP {
                description +=
                    ". See what is left, and set limits, at https://chatgpt.com/settings/usage";
            }
        }
        let code = reported
            .details
            .as_ref()
            .and_then(|details| details["error_code"].as_str());
        let names = [reported.code.as_deref(), reported.kind.as_deref(), code];
        let is = |known: &[&str]| {
            names
                .into_iter()
                .flatten()
                .any(|name| known.contains(&name))
        };
        // A 429 with a short retry-after can pass. A plan or budget at its limit cannot.
        let remedy = if matches!(
            otherwise,
            Remedy::SignIn | Remedy::KeyRefused | Remedy::NoCredit
        ) {
            otherwise
        } else if is(&[
            PLAN_USED_UP,
            "subscription_sharing_workplace_individual_usage_limit_exceeded",
            "usage_limit_reached",
            "enforced_spend_limit_reached",
            "GoUsageLimitError",
            "FreeUsageLimitError",
            "BudgetLimitError",
        ]) {
            let metadata = reported.metadata.as_ref().or(self.flat.metadata.as_ref());
            let reset = reported.reset(metadata, wait);
            Remedy::Limit(reset)
        } else if is(&["insufficient_quota", "CreditLimitExceeded"]) {
            Remedy::NoCredit
        } else if is(&[
            "model_not_found",
            "not_found_error",
            "usage_not_included",
            "RegionError",
            "EntitlementError",
        ]) || message.contains("Model is unavailable")
        {
            Remedy::NotOffered
        } else if is(&["context_length_exceeded", "request_too_large"])
            || message.contains("prompt is too long")
            || message.contains("exceed context limit")
        {
            Remedy::Shorten
        } else if is(&["invalid_prompt", "cyber_policy"]) {
            Remedy::None
        } else if matches!(otherwise, Remedy::Wait(_))
            && is(&["rate_limit_exceeded", "rate_limit_error"])
        {
            // It comes without the status 429 when the answer had begun.
            Remedy::RateLimit(wait)
        } else {
            otherwise
        };
        CallError::new(description, remedy)
    }
}

impl Reported {
    fn reset(&self, metadata: Option<&Value>, wait: u64) -> Option<Reset> {
        let opencode = || {
            let date = metadata?.get("resetsAt")?.as_str()?;
            let at = DateTime::parse_from_rfc3339(date).ok()?.timestamp_millis();
            Some(Reset::At(at.try_into().ok()?))
        };
        self.resets_at
            .and_then(|s| s.checked_mul(1000))
            .map(Reset::At)
            .or_else(opencode)
            .or_else(|| self.resets_in_seconds?.checked_mul(1000).map(Reset::After))
            .or_else(|| (wait > 0).then_some(Reset::After(wait)))
    }
}
