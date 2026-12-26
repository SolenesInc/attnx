//! What paid for one model call. It belongs to the event, not to the stored conversation.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Billing {
    #[serde(default)]
    pub payer: Payer,
    /// US dollars at the provider's list price for this request, including any surcharges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_cost: Option<f64>,
    /// US dollars the provider reports charging, not what the request used of a plan's allowance.
    /// On Go this is zero within the plan's limits. For BYOK it can be OpenCode's estimate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
}

/// A closed list. Nothing that a provider calls a new way to pay can go into telemetry as text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Payer {
    Key,
    Plan,
    Go,
    GoPlus,
    Balance,
    Byok,
    Free,
    #[default]
    #[serde(other)]
    Other,
}

impl Billing {
    /// OpenCode puts the charge beside `opencode`, not inside it. The prefix is not enough to
    /// tell who paid: a Go request can draw on the balance when the plan reaches a limit.
    pub(crate) fn opencode(cost: &Value, opencode: &Value) -> Self {
        let payer = match opencode["billing_source"].as_str() {
            Some("go") => Payer::Go,
            Some("go-plus") => Payer::GoPlus,
            Some("balance") => Payer::Balance,
            Some("byok") => Payer::Byok,
            Some("free") => Payer::Free,
            _ => Payer::Other,
        };
        Billing {
            payer,
            list_cost: opencode["list_cost"].as_f64(),
            cost: cost.as_f64(),
        }
    }
}
