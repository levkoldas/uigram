use super::*;

pub(super) enum Fields<'a> {
    None,
    Invoice(&'a Value),
    Payment { raw: &'a Value, successful: bool },
}

impl<'a> Fields<'a> {
    // Check conflicts before any other message classifier can return.
    pub(super) fn parse(value: &'a Value) -> Result<Self, UpdateError> {
        let present = |field| value.get(field).filter(|v| !v.is_null());
        let invoice = present("invoice");
        let received = present("successful_payment");
        let refunded = present("refunded_payment");
        if let Some(invoice) = invoice {
            if received.is_some()
                || refunded.is_some()
                || present("ephemeral_message_id").is_some()
                || present("receiver_user").is_some()
            {
                return Err(invalid("invoice summary has conflicting message fields"));
            }
            return Ok(Self::Invoice(invoice));
        }
        if received.is_some() && refunded.is_some() {
            return Err(invalid("conflicting payment service fields"));
        }
        if let Some(raw) = received.or(refunded) {
            if value.get("ephemeral_message_id").is_some() || present("receiver_user").is_some() {
                return Err(invalid("payment service is not ephemeral"));
            }
            return Ok(Self::Payment {
                raw,
                successful: received.is_some(),
            });
        }
        Ok(Self::None)
    }
}

pub(super) fn message(raw: &Value) -> Result<crate::invoice::Received, UpdateError> {
    let title = str_field(raw, "title")?;
    let description = str_field(raw, "description")?;
    let currency = str_field(raw, "currency")?;
    let total_amount = raw["total_amount"]
        .as_i64()
        .ok_or_else(|| invalid("invalid invoice amount"))?;
    let start_parameter = str_field(raw, "start_parameter")?;
    crate::invoice::Received::validate_summary(
        title,
        description,
        currency,
        total_amount,
        start_parameter,
    )
    .map_err(|e| invalid(&e.to_string()))?;
    Ok(crate::invoice::Received {
        title: title.to_owned(),
        description: description.to_owned(),
        currency: currency.to_owned(),
        total_amount,
        start_parameter: start_parameter.to_owned(),
        native: None,
    })
}
