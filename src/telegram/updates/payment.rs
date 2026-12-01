use super::*;
use crate::payment::{self, Charge, OrderInfo, Payment, Received, Refunded, SubscriptionChange};

fn address(raw: &tl::enums::PostAddress) -> ShippingAddress {
    let tl::enums::PostAddress::Address(v) = raw;
    ShippingAddress {
        country_code: v.country_iso2.clone(),
        state: v.state.clone(),
        city: v.city.clone(),
        street_line1: v.street_line1.clone(),
        street_line2: v.street_line2.clone(),
        post_code: v.post_code.clone(),
    }
}
pub(super) fn info(raw: &tl::enums::PaymentRequestedInfo) -> OrderInfo {
    let tl::enums::PaymentRequestedInfo::Info(v) = raw;
    OrderInfo {
        name: v.name.clone(),
        phone_number: v.phone.clone(),
        email: v.email.clone(),
        shipping_address: v.shipping_address.as_ref().map(address),
    }
}
fn charge(raw: &tl::enums::PaymentCharge) -> Charge {
    let tl::enums::PaymentCharge::Charge(v) = raw;
    Charge {
        telegram: v.id.clone(),
        provider: Some(v.provider_charge_id.clone()),
    }
}
pub(super) fn service(action: &tl::enums::MessageAction) -> Option<Payment> {
    let value = match action {
        tl::enums::MessageAction::PaymentSentMe(v) => Payment::Received(Received {
            currency: v.currency.clone(),
            total_amount: v.total_amount,
            payload: v.payload.clone().into(),
            charge: charge(&v.charge),
            shipping_option_id: v.shipping_option_id.clone(),
            order_info: v.info.as_ref().map(|value| Box::new(info(value))),
            recurring: v.recurring_init || v.recurring_used,
            first_recurring: v.recurring_init,
            subscription_until: v.subscription_until_date.map(i64::from),
        }),
        tl::enums::MessageAction::PaymentRefunded(v) => Payment::Refunded(Refunded {
            currency: v.currency.clone(),
            total_amount: v.total_amount,
            payload: v.payload.clone().map(Into::into),
            charge: charge(&v.charge),
            peer: Some(peer(&v.peer)),
        }),
        _ => return None,
    };
    value.validate().ok()?;
    Some(value)
}
pub(super) fn update(raw: &tl::enums::Update) -> Option<(Option<Target>, Option<UserId>, Event)> {
    use tl::enums::Update as U;
    let (user, query, value) = match raw {
        U::BotShippingQuery(v) => {
            let address = address(&v.shipping_address);
            payment::address(&address).ok()?;
            payment::payload(&v.payload).ok()?;
            (
                v.user_id,
                v.query_id,
                Event::Shipping {
                    query_id: v.query_id.into(),
                    payload: v.payload.clone().into(),
                    address,
                },
            )
        }
        U::BotPrecheckoutQuery(v) => {
            payment::payload(&v.payload).ok()?;
            payment::money(&v.currency, v.total_amount).ok()?;
            let order_info = v.info.as_ref().map(info);
            if let Some(info) = &order_info {
                info.validate().ok()?;
            }
            if v.shipping_option_id
                .as_ref()
                .is_some_and(|v| v.len() > 4096)
            {
                return None;
            }
            (
                v.user_id,
                v.query_id,
                Event::Checkout {
                    query_id: v.query_id.into(),
                    payload: v.payload.clone().into(),
                    currency: v.currency.clone(),
                    total_amount: v.total_amount,
                    shipping_option_id: v.shipping_option_id.clone(),
                    order_info,
                },
            )
        }
        U::BotStarsSubscription(v) => {
            let change = SubscriptionChange {
                user: UserId(v.user_id),
                payload: v.payload.clone().into(),
                canceled: v.canceled,
                payment_failed: v.payment_failed,
                restored: v.restored,
                unknown_state: None,
            };
            change.validate().ok()?;
            // This is a server lifecycle notification, not an authenticated action
            // by the subscriber. Applications may route using change.user.
            return Some((
                None,
                None,
                Event::StarSubscriptionChanged {
                    change: Box::new(change),
                },
            ));
        }
        _ => return None,
    };
    if user <= 0 || query == 0 {
        return None;
    }
    Some((
        Some(Target::Chat {
            peer: Peer::User(user),
            thread: None,
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        }),
        Some(UserId(user)),
        value,
    ))
}
