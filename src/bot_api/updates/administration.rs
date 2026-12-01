use super::{UpdateError, chat, invalid, optional_string, required_user, str_field, string};
use crate::{
    administration::*,
    event::{Event, QueryId},
    model::{BotId, Target, UserId},
};
use serde::Deserialize;
use serde_json::Value;

type Result<T> = std::result::Result<T, UpdateError>;
fn flag(value: &Value, field: &str) -> Result<bool> {
    value
        .get(field)
        .and_then(Value::as_bool)
        .ok_or_else(|| invalid("missing or invalid administration flag"))
}
fn optional_flag(value: &Value, field: &str) -> Result<Option<bool>> {
    value
        .get(field)
        .filter(|v| !v.is_null())
        .map(|_| flag(value, field))
        .transpose()
}
fn number(value: &Value, field: &str) -> Result<u64> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid("missing or invalid administration number"))
}
fn optional_number<T: TryFrom<u64>>(value: &Value, field: &str) -> Result<Option<T>> {
    value
        .get(field)
        .filter(|v| !v.is_null())
        .map(|_| {
            number(value, field)?
                .try_into()
                .map_err(|_| invalid("administration number out of range"))
        })
        .transpose()
}
fn field<'a>(value: &'a Value, name: &str) -> Result<&'a Value> {
    value
        .get(name)
        .ok_or_else(|| invalid("missing administration object"))
}

pub(super) fn update(
    name: &str,
    value: &Value,
    bot: BotId,
) -> Result<(Option<Target>, Option<UserId>, Event)> {
    let destination = chat(field(value, "chat")?)?;
    let actor = required_user(value.get("from"))?;
    let date = number(value, "date")?;
    let invitation = value
        .get("invite_link")
        .filter(|v| !v.is_null())
        .map(invite)
        .transpose()?;
    let event = if name == "chat_join_request" {
        let request = JoinRequest {
            chat: destination,
            user: actor,
            date,
            bio: optional_string(value, "bio")?,
            invite: invitation,
            details: JoinRequestDetails::BotApi {
                user_chat_id: field(value, "user_chat_id")?
                    .as_i64()
                    .ok_or_else(|| invalid("invalid join requester chat ID"))?,
            },
            query_id: optional_string(value, "query_id")?.map(QueryId::BotApi),
        };
        request.validate().map_err(|e| invalid(&e.to_string()))?;
        Event::JoinRequest {
            request: Box::new(request),
        }
    } else {
        let before = member(field(value, "old_chat_member")?)?;
        let after = member(field(value, "new_chat_member")?)?;
        if name == "my_chat_member" && after.user.0 != bot.0 {
            return Err(invalid(
                "my_chat_member does not refer to the receiving bot",
            ));
        }
        let change = MembershipChange {
            chat: destination,
            actor,
            user: after.user,
            date,
            affects_bot: after.user.0 == bot.0,
            transition: Transition::BotApi {
                before,
                after,
                via_join_request: optional_flag(value, "via_join_request")?,
                via_chat_folder_invite_link: optional_flag(value, "via_chat_folder_invite_link")?,
            },
            invite: invitation,
        };
        change.validate().map_err(|e| invalid(&e.to_string()))?;
        Event::MembershipChanged {
            change: Box::new(change),
        }
    };
    Ok((
        Some(Target::Chat {
            peer: destination,
            thread: None,
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        }),
        Some(actor),
        event,
    ))
}

pub(crate) fn member(value: &Value) -> Result<HttpMember> {
    Ok(HttpMember {
        user: member_user(value)?,
        status: member_status(value)?,
    })
}

pub(in crate::bot_api) fn member_user(value: &Value) -> Result<UserId> {
    required_user(value.get("user"))
}

pub(in crate::bot_api) fn member_status(value: &Value) -> Result<HttpStatus> {
    Ok(match str_field(value, "status")? {
        "creator" => HttpStatus::Owner {
            is_anonymous: flag(value, "is_anonymous")?,
            custom_title: optional_string(value, "custom_title")?,
        },
        "administrator" => HttpStatus::Administrator {
            can_be_edited: flag(value, "can_be_edited")?,
            rights: HttpAdministratorRights::deserialize(value)
                .map_err(|_| invalid("invalid administrator rights"))?,
            custom_title: optional_string(value, "custom_title")?,
        },
        "member" => HttpStatus::Member {
            tag: optional_string(value, "tag")?,
            until_date: optional_number(value, "until_date")?,
        },
        "restricted" => HttpStatus::Restricted {
            tag: optional_string(value, "tag")?,
            is_member: flag(value, "is_member")?,
            permissions: HttpPermissions::deserialize(value)
                .map_err(|_| invalid("invalid restricted-member permissions"))?,
            until_date: number(value, "until_date")?,
        },
        "left" => HttpStatus::Left,
        "kicked" => HttpStatus::Banned {
            until_date: number(value, "until_date")?,
        },
        name => HttpStatus::Unknown { name: name.into() },
    })
}

pub(crate) fn invite(value: &Value) -> Result<Invite> {
    let invite = Invite::BotApi(HttpInvite {
        link: string(value, "invite_link")?,
        creator: required_user(value.get("creator"))?,
        creates_join_request: flag(value, "creates_join_request")?,
        is_primary: flag(value, "is_primary")?,
        is_revoked: flag(value, "is_revoked")?,
        name: optional_string(value, "name")?,
        expire_date: optional_number(value, "expire_date")?,
        member_limit: optional_number(value, "member_limit")?,
        pending_join_request_count: optional_number(value, "pending_join_request_count")?,
        subscription_period: optional_number(value, "subscription_period")?,
        subscription_price: optional_number(value, "subscription_price")?,
    });
    invite.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(invite)
}
