use super::*;
use crate::widget::{DataChanged, Id, Origin, Query, QueryKind, Wallet};

pub(super) fn message(
    message: &tl::types::Message,
    value: &tl::types::MessageMediaWidget,
) -> Option<crate::widget::Received> {
    if message.message.len() > 65_536 {
        return None;
    }
    let (caption, caption_entities) = super::text::text(
        &message.message,
        message.entities.as_deref().unwrap_or_default(),
    )?
    .into_parts();
    let mut received = project_media(value)?;
    received.caption = caption;
    received.caption_entities = caption_entities;
    received.caption_above = message.invert_media;
    received.validate().ok()?;
    Some(received)
}

pub(super) fn media(value: &tl::types::MessageMediaWidget) -> Option<crate::widget::Received> {
    let received = project_media(value)?;
    received.validate().ok()?;
    Some(received)
}

fn project_media(value: &tl::types::MessageMediaWidget) -> Option<crate::widget::Received> {
    if value.width < 0 || value.height < 0 {
        return None;
    }
    let mut scratch = [0; crate::widget::content::MAX_HTML_BYTES + 1];
    Some(crate::widget::Received {
        protocol: crate::receipt::Protocol::Native,
        id: value.widget_id.map(Id::Native),
        width: (value.width != 0).then_some(value.width),
        height: (value.height != 0).then_some(value.height),
        html: crate::widget::content::unpack(&value.payload, &mut scratch)
            .ok()?
            .to_owned(),
        public_data: value.public_data.clone(),
        chat_data: value.chat_data.clone(),
        native: Some(crate::widget::NativeMetadata {
            is_copy: value.is_copy,
            can_query: value.can_query,
            background_query: value.background_query,
            public_data_hash: value.public_data_hash,
        }),
        caption: String::new(),
        caption_entities: Default::default(),
        caption_above: false,
    })
}

fn wallet(value: &tl::enums::UserWallet) -> Wallet {
    let tl::enums::UserWallet::Wallet(value) = value;
    Wallet {
        address: value.address.clone(),
        amount: value.balance.to_string(),
        public_key: value.public_key.clone().map(Into::into),
        state_init: value.state_init.clone().map(Into::into),
    }
}

fn kind(value: &tl::enums::WidgetQueryType) -> QueryKind {
    match value {
        tl::enums::WidgetQueryType::Data(value) => QueryKind::Data {
            with_wallet: Some(value.with_wallet),
        },
        tl::enums::WidgetQueryType::SignData(value) => {
            let tl::enums::DataJson::Json(data) = &value.sign_data;
            QueryKind::SignData {
                wallet: wallet(&value.wallet),
                signed_data: data.data.clone(),
            }
        }
        tl::enums::WidgetQueryType::SentTransaction(value) => QueryKind::SentTransaction {
            wallet: wallet(&value.wallet),
            message_hash: value.msg_hash.clone(),
        },
    }
}

pub(super) fn update(
    bot: BotId,
    value: &tl::enums::Update,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    use tl::enums::Update as U;
    let (id, from, origin, widget, query_kind, data, card) = match value {
        U::MessageWidgetData(value) => {
            let change = DataChanged {
                peer: peer(&value.peer),
                message: MessageId(value.msg_id),
                public_data: value.public_data.clone(),
                public_data_hash: value.public_data_hash,
                chat_data: value.chat_data.clone(),
                pts: value.pts,
                pts_count: value.pts_count,
            };
            change.validate().ok()?;
            return Some((
                Some(crate::widget::chat_target(change.peer)),
                None,
                Event::WidgetDataChanged {
                    change: Box::new(change),
                },
            ));
        }
        U::BotWidgetQuery(value) => (
            value.query_id,
            value.user_id,
            Origin::Message {
                peer: peer(&value.peer),
                message: MessageId(value.msg_id),
                chat_instance: value.chat_instance.to_string(),
                chat_type: (!value.chat_type.is_empty()).then(|| value.chat_type.clone()),
            },
            value.widget_id,
            &value.query_type,
            &value.data,
            &value.wallet_card,
        ),
        U::InlineBotWidgetQuery(value) => {
            super::super::guest::inline_dc(&value.inline_message_id)?;
            (
                value.query_id,
                value.user_id,
                Origin::Inline {
                    message: encode_inline_id(&value.inline_message_id),
                    chat_instance: value.chat_instance.to_string(),
                    chat_type: (!value.chat_type.is_empty()).then(|| value.chat_type.clone()),
                },
                value.widget_id,
                &value.query_type,
                &value.data,
                &value.wallet_card,
            )
        }
        U::BotWidgetCopyQuery(value) => (
            value.query_id,
            value.user_id,
            Origin::SharedCopy,
            Some(value.widget_id),
            &value.query_type,
            &value.data,
            &value.wallet_card,
        ),
        _ => return None,
    };
    if id == 0 || from <= 0 || data.is_empty() || data.len() > 64 {
        return None;
    }
    let query = Query {
        id: id.into(),
        from: UserId(from),
        origin,
        widget: widget.map(Id::Native),
        kind: kind(query_kind),
        data: data.clone().into(),
        wallet_card: card
            .as_ref()
            .map(|value| super::super::wallet::card(bot, value))
            .transpose()
            .ok()?,
    };
    query.validate().ok()?;
    Some((
        query.origin.target(),
        Some(query.from),
        Event::WidgetQuery {
            query: Box::new(query),
        },
    ))
}
