use super::*;
pub(super) fn event(
    bot: BotId,
    value: &Value,
    sender: Option<Peer>,
    edited: bool,
    outgoing: bool,
) -> Result<Option<Event>, UpdateError> {
    let Some(transfer) = value.get("ton_wallet_transfer").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    if [
        "ephemeral_message_id",
        "receiver_user",
        "gift",
        "gift_upgrade_sent",
        "unique_gift",
        "widget",
    ]
    .iter()
    .any(|k| value.get(*k).is_some_and(|v| !v.is_null()))
    {
        return Err(invalid("ambiguous or ephemeral wallet service"));
    }
    let transfer = super::super::wallet::transfer(bot, transfer)
        .map_err(|_| invalid("invalid wallet transfer"))?;
    Ok(Some(Event::WalletTransfer {
        id: message_id(value, "message_id")?,
        sender,
        transfer: Box::new(transfer),
        edited,
        outgoing,
    }))
}
