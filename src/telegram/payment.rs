//! Native checkout answers, Stars refunds and subscription controls.
use super::{GrammersTransport, PeerResolver, io, mapping};
use crate::{
    event::RawFormat,
    model::{BotId, Peer},
    payment::{
        self, Action, CheckoutResponse, Command, MAX_RESPONSE_BYTES, Outcome, ShippingResponse,
        Transport, invalid, uncertain,
    },
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub enum Request {
    Shipping(tl::functions::messages::SetBotShippingResults),
    Checkout(tl::functions::messages::SetBotPrecheckoutResults),
    Refund(tl::functions::payments::RefundStarsCharge),
    Subscription(tl::functions::payments::BotCancelStarsSubscription),
}

pub(crate) fn canonical_updates(bytes: &[u8]) -> bool {
    io::decode_canonical::<tl::enums::Updates>(bytes).is_ok()
}

pub fn payment_request(
    bot: BotId,
    command: &Command,
    user: Option<tl::enums::InputPeer>,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    if command.action.query().is_some() && user.is_some() {
        return Err(invalid("payment queries do not require a resolved peer"));
    }
    let input_user = || {
        mapping::input_user(
            user.ok_or_else(|| invalid("payment operation requires a resolved user"))?,
            command.action.user(),
        )
    };
    Ok(match &command.action {
        Action::Shipping { query, response } => {
            Request::Shipping(tl::functions::messages::SetBotShippingResults {
                query_id: query.id.as_mtproto().expect("validated native query"),
                error: match response {
                    ShippingResponse::Reject { message } => Some(message.clone()),
                    _ => None,
                },
                shipping_options: match response {
                    ShippingResponse::Options(options) => Some(
                        options
                            .iter()
                            .map(|v| {
                                tl::types::ShippingOption {
                                    id: v.id.clone(),
                                    title: v.title.clone(),
                                    prices: v
                                        .prices
                                        .iter()
                                        .map(|p| {
                                            tl::types::LabeledPrice {
                                                label: p.label.clone(),
                                                amount: p.amount,
                                            }
                                            .into()
                                        })
                                        .collect(),
                                }
                                .into()
                            })
                            .collect(),
                    ),
                    _ => None,
                },
            })
        }
        Action::Checkout { query, response } => {
            Request::Checkout(tl::functions::messages::SetBotPrecheckoutResults {
                success: matches!(response, CheckoutResponse::Approve),
                query_id: query.id.as_mtproto().expect("validated native query"),
                error: match response {
                    CheckoutResponse::Reject { message } => Some(message.clone()),
                    _ => None,
                },
            })
        }
        Action::RefundStars { charge_id, .. } => {
            Request::Refund(tl::functions::payments::RefundStarsCharge {
                user_id: input_user()?,
                charge_id: charge_id.clone(),
            })
        }
        Action::SetSubscription {
            charge_id,
            canceled,
            ..
        } => Request::Subscription(tl::functions::payments::BotCancelStarsSubscription {
            restore: !canceled,
            user_id: input_user()?,
            charge_id: charge_id.clone(),
        }),
    })
}
pub fn payment_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    if command.protocol != Protocol::Native {
        return Err(invalid("payment command identity mismatch"));
    }
    let outcome = Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    };
    outcome.validate()?;
    Ok(outcome)
}
async fn prepare(
    bot: BotId,
    command: &Command,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<Request, TransportError> {
    let user = if command.action.query().is_some() {
        None
    } else {
        Some(io::resolve(resolver, Peer::User(command.action.user().0), cancel).await?)
    };
    payment_request(bot, command, user)
}
#[async_trait::async_trait]
impl Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute_payment(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let deadline = command.checkout_deadline()?;
        let admission = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        );
        let _permit = if let Some(deadline) = deadline {
            // Admission has not dispatched an RPC. Expiry here is definite;
            // the mutation window below keeps its separate uncertain outcome.
            crate::time::before_deadline(deadline, admission)
                .await
                .ok_or_else(|| {
                    invalid("checkout query expired waiting for native adapter admission")
                })??
        } else {
            admission.await?
        };
        let request = prepare(self.bot, command, self.resolver.as_ref(), cancel).await?;
        let response = payment::dispatch(deadline, cancel, async {
            match request {
                Request::Shipping(v) => io::invoke_wire::<4, _>(&self.client, &v, None).await,
                Request::Checkout(v) => io::invoke_wire::<4, _>(&self.client, &v, None).await,
                Request::Refund(v) => {
                    io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &v, None).await
                }
                Request::Subscription(v) => io::invoke_wire::<4, _>(&self.client, &v, None).await,
            }
        })
        .await?;
        payment_response(command, response.ok_or_else(uncertain)?)
    }
}
