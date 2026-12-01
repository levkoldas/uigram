use super::*;
use crate::payment::{Charge, OrderInfo, Payment, Received, Refunded, SubscriptionChange};

pub(super) fn subscription(value: &Value) -> Result<Event, UpdateError> {
    let state = str_field(value, "state")?;
    let change = SubscriptionChange {
        user: required_user(value.get("user"))?,
        payload: string(value, "invoice_payload")?.into(),
        canceled: state == "canceled",
        payment_failed: state == "failed",
        restored: state == "active",
        unknown_state: (!matches!(state, "canceled" | "active" | "failed")).then(|| state.into()),
    };
    change.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(Event::StarSubscriptionChanged {
        change: Box::new(change),
    })
}

pub(super) fn order_info(value: &Value) -> Result<Option<OrderInfo>, UpdateError> {
    let Some(info) = value.get("order_info").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    if info
        .get("shipping_address")
        .is_some_and(|address| !(address.is_null() || address.is_object()))
    {
        return Err(invalid("invalid payment shipping address"));
    }
    let HttpObject(value) = HttpObject::<OrderInfo>::deserialize(info)
        .map_err(|_| invalid("invalid payment order information"))?;
    value.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(Some(value))
}
fn flag(value: &Value, key: &str) -> Result<bool, UpdateError> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(v)) => Ok(*v),
        _ => Err(invalid("invalid payment flag")),
    }
}
pub(super) fn service(raw: &Value, successful: bool) -> Result<Payment, UpdateError> {
    let currency = string(raw, "currency")?;
    let total_amount = raw["total_amount"]
        .as_i64()
        .ok_or_else(|| invalid("invalid payment amount"))?;
    let payload = string(raw, "invoice_payload")?.into();
    let charge = Charge {
        telegram: string(raw, "telegram_payment_charge_id")?,
        provider: if successful {
            Some(string(raw, "provider_payment_charge_id")?)
        } else {
            optional_string(raw, "provider_payment_charge_id")?
        },
    };
    let value = if successful {
        let subscription_until = raw
            .get("subscription_expiration_date")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_i64()
                    .ok_or_else(|| invalid("invalid subscription expiration"))
            })
            .transpose()?;
        Payment::Received(Received {
            currency,
            total_amount,
            payload,
            charge,
            shipping_option_id: optional_string(raw, "shipping_option_id")?,
            order_info: order_info(raw)?.map(Box::new),
            recurring: flag(raw, "is_recurring")?,
            first_recurring: flag(raw, "is_first_recurring")?,
            subscription_until,
        })
    } else {
        Payment::Refunded(Refunded {
            currency,
            total_amount,
            payload: Some(payload),
            charge,
            peer: None,
        })
    };
    value.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(value)
}
