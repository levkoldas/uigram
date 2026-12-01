//! Invoice content and purchase terms for outgoing Telegram messages.

use crate::{
    event::RawFormat,
    model::BotId,
    operation,
    payment::Price,
    receipt::Protocol,
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

mod received;
pub use received::{ExtendedMedia, NativeData, NativeReceived, Received, ReceivedPhoto};

pub const MONTH: i32 = 30 * 24 * 60 * 60;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_PROVIDER_DATA_BYTES: usize = 65536;
pub type Journal = operation::Journal<Command>;
pub type Error = operation::Error<Outcome>;
pub type Status = operation::Status<Outcome>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Resolution = operation::Resolution<Outcome>;
pub use operation::Config;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("invoice export has no valid link acknowledgement".into())
}
fn text(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max
}
fn characters(value: &str, max: usize) -> bool {
    !value.is_empty() && value.chars().count() <= max
}
pub(crate) fn web_url(value: &str) -> bool {
    text(value, 4096)
        && !value.chars().any(|c| c.is_control() || c.is_whitespace())
        && url::Url::parse(value).is_ok_and(|u| {
            matches!(u.scheme(), "http" | "https")
                && u.host_str().is_some()
                && u.username().is_empty()
                && u.password().is_none()
        })
}
fn image_mime(value: &str) -> bool {
    value.len() <= 255
        && value.strip_prefix("image/").is_some_and(|subtype| {
            subtype
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                && subtype.bytes().all(|b| {
                    b.is_ascii_alphanumeric()
                        || matches!(
                            b,
                            b'!' | b'#' | b'$' | b'&' | b'-' | b'^' | b'_' | b'.' | b'+'
                        )
                })
        })
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomerFields {
    pub name: bool,
    pub phone: bool,
    pub email: bool,
    pub shipping_address: bool,
    pub phone_to_provider: bool,
    pub email_to_provider: bool,
    pub flexible_shipping: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tips {
    pub maximum: i64,
    pub suggested: Vec<i64>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Photo {
    pub url: String,
    pub size: Option<u32>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    /// Overrides native MIME inference. HTTP has no corresponding parameter.
    pub native_mime_type: Option<String>,
}
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeOptions {
    pub test: bool,
    /// Provider recurring-payment flag; separate from Stars' subscription period.
    pub recurring: bool,
    pub terms_url: Option<String>,
    /// Forwarded-message deep-link policy in native inputMediaInvoice. HTTP link
    /// creation has no start_parameter (its sendInvoice method does).
    pub start_parameter: Option<String>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Invoice {
    pub title: String,
    pub description: String,
    pub payload: Bytes,
    pub currency: String,
    pub prices: Vec<Price>,
    pub provider_token: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::codec::json_value::deserialize_option"
    )]
    pub provider_data: Option<Value>,
    pub photo: Option<Photo>,
    pub customer: CustomerFields,
    pub tips: Option<Tips>,
    pub subscription_period: Option<i32>,
    pub native: NativeOptions,
}
impl Invoice {
    pub fn stars(
        title: impl Into<String>,
        description: impl Into<String>,
        payload: impl Into<Bytes>,
        amount: i64,
    ) -> Self {
        let title = title.into();
        Self {
            prices: vec![Price {
                label: title.clone(),
                amount,
            }],
            title,
            description: description.into(),
            payload: payload.into(),
            currency: "XTR".into(),
            provider_token: None,
            provider_data: None,
            photo: None,
            customer: CustomerFields::default(),
            tips: None,
            subscription_period: None,
            native: NativeOptions::default(),
        }
    }
    pub fn total(&self) -> Result<i64, TransportError> {
        self.prices.iter().try_fold(0i64, |sum, p| {
            sum.checked_add(p.amount)
                .ok_or_else(|| invalid("invoice amount overflow"))
        })
    }
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        self.validate_inner(Some(protocol))
    }
    /// Validate the definition without choosing a transport. Protocol-specific
    /// restrictions are checked again by adapters before any render cleanup.
    pub fn validate_definition(&self) -> Result<(), TransportError> {
        self.validate_inner(None)
    }
    fn validate_inner(&self, protocol: Option<Protocol>) -> Result<(), TransportError> {
        if !characters(&self.title, 32)
            || !characters(&self.description, 255)
            || self.payload.is_empty()
            || self.payload.len() > 128
            || self.prices.is_empty()
            || self.prices.len() > 1000
            || self.prices.iter().any(|p| !text(&p.label, 4096))
        {
            return Err(invalid("invalid invoice text, payload or price breakdown"));
        }
        let amount = self.total()?;
        crate::payment::money(&self.currency, amount)?;
        if amount == 0 {
            return Err(invalid("invoice total must be positive"));
        }
        if self.currency == "XTR" {
            if self.prices.len() != 1
                || self.provider_token.as_ref().is_some_and(|s| !s.is_empty())
                || self.provider_data.is_some()
                || self.tips.is_some()
                || self.customer != CustomerFields::default()
            {
                return Err(invalid(
                    "Stars invoices require one price and no provider, tips or customer fields",
                ));
            }
        } else if self.provider_token.as_ref().is_none_or(|s| !text(s, 4096)) {
            return Err(invalid("provider invoices require a provider token"));
        }
        if self
            .provider_data
            .as_ref()
            .is_some_and(|v| crate::codec::check_size(v, MAX_PROVIDER_DATA_BYTES).is_err())
        {
            return Err(invalid("invoice provider data exceeds resource bound"));
        }
        if let Some(tips) = &self.tips
            && (tips.maximum < 0
                || tips.suggested.len() > 4
                || tips.suggested.iter().any(|v| *v <= 0 || *v > tips.maximum)
                || tips.suggested.array_windows::<2>().any(|[a, b]| a >= b)
                || amount.checked_add(tips.maximum).is_none())
        {
            return Err(invalid("invalid invoice tips"));
        }
        // Native maximum is dynamic stars_subscription_amount_max. The server
        // checks its current configuration; do not freeze HTTP's limit here.
        if let Some(period) = self.subscription_period
            && (self.currency != "XTR"
                || period != MONTH
                || protocol == Some(Protocol::BotApi) && amount > 10_000)
        {
            return Err(invalid(
                "invalid invoice subscription period, currency or HTTP price",
            ));
        }
        if self.native.terms_url.as_ref().is_some_and(|v| !web_url(v))
            || self.native.start_parameter.as_ref().is_some_and(|v| {
                !text(v, 64)
                    || !v
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            })
        {
            return Err(invalid("invalid native invoice terms or start parameter"));
        }
        if protocol == Some(Protocol::BotApi) {
            if std::str::from_utf8(&self.payload).is_err() {
                return Err(invalid("HTTP invoice payload must be UTF-8"));
            }
            if self.native != NativeOptions::default() {
                return Err(TransportError::Unsupported(
                    "HTTP invoice links cannot represent native invoice options".into(),
                ));
            }
        }
        if let Some(photo) = &self.photo {
            if !web_url(&photo.url)
                || [photo.size, photo.width, photo.height]
                    .into_iter()
                    .flatten()
                    .any(|v| v == 0 || v > i32::MAX as u32)
                || photo
                    .native_mime_type
                    .as_ref()
                    .is_some_and(|v| !image_mime(v))
            {
                return Err(invalid("invalid invoice photo metadata"));
            }
            if protocol == Some(Protocol::Native) && photo.width.is_some() != photo.height.is_some()
            {
                return Err(TransportError::Unsupported(
                    "native invoice photos require both dimensions or neither".into(),
                ));
            }
            if protocol == Some(Protocol::BotApi) && photo.native_mime_type.is_some() {
                return Err(TransportError::Unsupported(
                    "HTTP invoice photos have no MIME parameter".into(),
                ));
            }
        }
        Ok(())
    }
}

/// Invoice message content. Purchase details are immutable after sending; only
/// its keyboard can be edited. A changed definition requires a new message.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outgoing {
    pub invoice: Invoice,
    /// Nonempty bot start parameter for forwarded copies. None keeps the direct
    /// Pay action. Inline invoices cannot express this forwarding policy.
    pub start_parameter: Option<String>,
}
impl From<Invoice> for Outgoing {
    fn from(invoice: Invoice) -> Self {
        Self {
            invoice,
            start_parameter: None,
        }
    }
}
impl Outgoing {
    /// A message acknowledgement proves publication of the visible invoice
    /// summary, not payment, fulfillment, or the unreturned provider payload.
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn confirm_summary(
        &self,
        title: Option<&str>,
        description: Option<&str>,
        currency: Option<&str>,
        amount: Option<i64>,
        start: Option<&str>,
    ) -> Result<(), TransportError> {
        if title == Some(self.invoice.title.as_str())
            && description == Some(self.invoice.description.as_str())
            && currency == Some(self.invoice.currency.as_str())
            && amount == Some(self.invoice.total()?)
            && start == Some(self.start_parameter().unwrap_or(""))
        {
            Ok(())
        } else {
            Err(TransportError::Uncertain(
                "invoice message acknowledgement does not match the requested summary".into(),
            ))
        }
    }
    pub fn start_parameter(&self) -> Option<&str> {
        self.start_parameter
            .as_deref()
            .or(self.invoice.native.start_parameter.as_deref())
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        self.invoice.validate_definition()?;
        if self.invoice.subscription_period.is_some() {
            return Err(invalid(
                "Stars subscription invoices may only be exported as links",
            ));
        }
        if self.start_parameter.is_some() && self.invoice.native.start_parameter.is_some() {
            return Err(invalid("invoice forwarding policy is specified twice"));
        }
        if self.start_parameter.as_ref().is_some_and(|v| {
            !text(v, 64)
                || !v
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        }) {
            return Err(invalid("invalid invoice forwarding start parameter"));
        }
        Ok(())
    }
    pub fn validate_protocol(&self, protocol: Protocol) -> Result<(), TransportError> {
        self.validate()?;
        self.invoice.validate(protocol)
    }
    pub fn validate_context(
        &self,
        scope: &crate::model::Scope,
        ephemeral: bool,
    ) -> Result<(), TransportError> {
        self.validate()?;
        if ephemeral || matches!(scope.target, crate::model::Target::Guest { .. }) {
            return Err(invalid(
                "invoice messages cannot use ephemeral or guest render targets",
            ));
        }
        if matches!(scope.target, crate::model::Target::Inline { .. })
            && self.start_parameter().is_some()
        {
            return Err(invalid(
                "inline invoices have no forwarding start parameter",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub invoice: Box<Invoice>,
    pub business_connection: Option<String>,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil() || self.bot.0 <= 0 || self.bot != bot || self.protocol != protocol {
            return Err(invalid("invoice command identity mismatch"));
        }
        self.invoice.validate(protocol)?;
        if self.business_connection.as_ref().is_some_and(|id| {
            !text(id, 4096)
                || id.chars().any(char::is_control)
                || protocol == Protocol::BotApi && self.invoice.currency != "XTR"
        }) {
            return Err(invalid(
                "invalid business connection or non-Stars HTTP business invoice",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub url: String,
    pub raw: RawResponse,
}
pub(crate) fn http_link(bytes: &[u8]) -> Result<std::borrow::Cow<'_, str>, TransportError> {
    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Link<'a>(#[serde(borrow)] std::borrow::Cow<'a, str>);

    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let Link(url) = crate::receipt::http_success(bytes).ok_or_else(uncertain)?;
    if !web_url(&url) {
        return Err(uncertain());
    }
    Ok(url)
}

fn native_link_matches(bytes: &[u8], url: &str) -> bool {
    // payments.exportedInvoice#aed0cbd9 contains exactly one TL string.
    // Compare it in place so validation does not depend on the Telegram feature.
    let Some(body) = bytes.strip_prefix(&0xaed0_cbd9u32.to_le_bytes()) else {
        return false;
    };
    let len = url.len();
    let [lo, hi, high, _] = (len as u32).to_le_bytes();
    let short = [lo];
    let long = [254, lo, hi, high];
    let prefix: &[u8] = if len < 254 { &short } else { &long };
    let padding = (4 - (prefix.len() + len) % 4) % 4;
    body.strip_prefix(prefix)
        .and_then(|rest| rest.strip_prefix(url.as_bytes()))
        .is_some_and(|rest| rest == &[0u8; 3][..padding])
}

impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot, self.command.protocol)?;
        match (&self.raw.format, self.command.protocol) {
            (RawFormat::BotApi, Protocol::BotApi)
                if http_link(&self.raw.bytes)?.as_ref() == self.url.as_str() =>
            {
                Ok(())
            }
            (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                if web_url(&self.url) && native_link_matches(&self.raw.bytes, &self.url) =>
            {
                Ok(())
            }
            _ => Err(uncertain()),
        }
    }
}
macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$ (
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+};
}
redacted!(Photo, NativeOptions, Invoice, Outgoing, Command, Outcome);

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn create_invoice_link(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError>;
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "uigram:invoice:";
    const VIEWPORT: &'static str = "__uigram_invoice";
    const RECEIPT_OVERHEAD: usize = 4 * MAX_RESPONSE_BYTES + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)
    }
}
impl operation::Outcome for Outcome {
    type Command = Command;
    fn command(&self) -> &Command {
        &self.command
    }
    fn validate(&self) -> Result<(), TransportError> {
        self.validate()
    }
    fn complete(&self) -> bool {
        true
    }
    fn has_deliveries(&self) -> bool {
        true
    }
    fn preserves(&self, partial: &Self) -> bool {
        self == partial
    }
}
#[async_trait::async_trait]
impl<T: Transport + ?Sized> operation::Transport<Command> for T {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        self.protocol()
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        self.create_invoice_link(command, cancel).await
    }
}
impl operation::Journal<Command> {
    pub async fn create_invoice_link(
        &self,
        transport: &(impl Transport + ?Sized),
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, Error> {
        self.execute(transport, command, cancel).await
    }
}
