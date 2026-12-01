//! Rich content mapped through the published Grammers TL schema.
use super::{GrammersTransport, media};
use crate::{
    keyboard::ButtonStyle,
    model::{MediaKind, MediaReference, MediaSource, Peer, Scope, Target, UserId},
    rich::{self, *},
    transport::TransportError,
};
use grammers_client::tl;
use std::collections::{BTreeMap, BTreeSet};

pub fn validate(scope: &Scope, message: &RichMessage, draft: bool) -> Result<(), TransportError> {
    validate_in_context(scope, message, Context::message(draft), None)
}

#[derive(Clone, Copy)]
pub(super) enum Context {
    Message,
    Draft,
    Ephemeral,
    CallbackReply,
}

impl Context {
    fn message(draft: bool) -> Self {
        if draft { Self::Draft } else { Self::Message }
    }
}

pub(super) struct Validated<'a> {
    scope: &'a Scope,
    message: &'a RichMessage,
    mentions: BTreeSet<UserId>,
}

pub(super) fn inspect<'a>(
    scope: &'a Scope,
    message: &'a RichMessage,
    context: Context,
) -> Result<Validated<'a>, TransportError> {
    let mut mentions = BTreeSet::new();
    validate_in_context(
        scope,
        message,
        context,
        Some(&mut |user| {
            mentions.insert(user);
        }),
    )?;
    Ok(Validated {
        scope,
        message,
        mentions,
    })
}

pub(super) fn validate_in_context(
    scope: &Scope,
    message: &RichMessage,
    context: Context,
    mentions: Option<&mut dyn FnMut(UserId)>,
) -> Result<(), TransportError> {
    let draft = matches!(context, Context::Draft);
    let ephemeral = matches!(context, Context::Ephemeral | Context::CallbackReply);
    let native_expandable_quotes = message
        .inspect_context(scope, ephemeral, draft, mentions, draft)
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    if !native_expandable_quotes {
        return Err(TransportError::Unsupported(
            "native expandable blockquotes require a single paragraph".into(),
        ));
    }
    let reusable = draft
        || (!matches!(context, Context::CallbackReply)
            && matches!(scope.target, Target::Inline { .. }));
    for item in message.media.values() {
        media::validate(scope.bot, item)?;
        if item.options.cover.is_some() || item.options.start_timestamp.is_some() {
            return Err(TransportError::Unsupported("native rich messages carry document identities without per-message video covers or playback offsets".into()));
        }
        if reusable && !matches!(item.source, MediaSource::Reference(_)) {
            return Err(TransportError::Unsupported(
                "native rich drafts and inline edits require reusable media references".into(),
            ));
        }
    }
    Ok(())
}

fn button_style(style: Option<ButtonStyle>) -> Option<tl::enums::RichButtonStyle> {
    style.map(|style| super::keyboard::style_flags(Some(style)).into())
}
fn button_action(action: &ButtonAction) -> tl::enums::InlineButtonType {
    match action {
        ButtonAction::Callback(data) => tl::types::InlineButtonTypeCallback {
            requires_password: false,
            data: data.as_bytes().to_vec(),
        }
        .into(),
        ButtonAction::Url(url) => tl::types::InlineButtonTypeUrl { url: url.clone() }.into(),
        ButtonAction::WebApp(url) => tl::types::InlineButtonTypeWebView { url: url.clone() }.into(),
        ButtonAction::CopyText(copy_text) => tl::types::InlineButtonTypeCopy {
            copy_text: copy_text.clone(),
        }
        .into(),
        ButtonAction::Disabled => tl::types::InlineButtonTypeDisabled {}.into(),
        ButtonAction::Login {
            url,
            forward_text,
            request_write_access,
        } => tl::types::InputInlineButtonTypeUrlAuth {
            request_write_access: *request_write_access,
            fwd_text: forward_text.clone(),
            url: url.clone(),
            bot: None,
        }
        .into(),
        ButtonAction::SwitchInline {
            query,
            current_chat,
        } => tl::types::InlineButtonTypeSwitchInline {
            same_peer: *current_chat,
            query: query.clone(),
            peer_types: None,
        }
        .into(),
        ButtonAction::ChooseInline {
            query,
            users,
            bots,
            groups,
            channels,
        } => {
            use tl::enums::InlineQueryPeerType as P;
            let mut peers = Vec::new();
            if *users {
                peers.push(P::Pm);
            }
            if *bots {
                peers.push(P::BotPm);
            }
            if *groups {
                peers.extend([P::Chat, P::Megagroup]);
            }
            if *channels {
                peers.push(P::Broadcast);
            }
            tl::types::InlineButtonTypeSwitchInline {
                same_peer: false,
                query: query.clone(),
                peer_types: Some(peers),
            }
            .into()
        }
    }
}
pub(crate) fn text(value: &rich::RichText) -> tl::enums::RichText {
    use rich::RichText as T;
    match value {
        T::Plain(value) => tl::types::TextPlain {
            text: value.clone(),
        }
        .into(),
        T::Concat(values) => tl::types::TextConcat {
            texts: values.iter().map(text).collect(),
        }
        .into(),
        T::Styled { style, text: child } => {
            let text = text(child);
            match style {
                Style::Bold => tl::types::TextBold { text }.into(),
                Style::Italic => tl::types::TextItalic { text }.into(),
                Style::Underline => tl::types::TextUnderline { text }.into(),
                Style::Strike => tl::types::TextStrike { text }.into(),
                Style::Spoiler => tl::types::TextSpoiler { text }.into(),
                Style::Code => tl::types::TextFixed { text }.into(),
                Style::Subscript => tl::types::TextSubscript { text }.into(),
                Style::Superscript => tl::types::TextSuperscript { text }.into(),
                Style::Marked => tl::types::TextMarked { text }.into(),
                // Like TDLib, leave automatic classifications to the server's
                // entity detector; these output tags do not force input entities.
                Style::Mention
                | Style::Hashtag
                | Style::Cashtag
                | Style::BotCommand
                | Style::BankCard
                | Style::TonAddress => text,
            }
        }
        T::Date {
            text: child,
            unix_time,
            format,
        } => {
            let [
                relative,
                short_time,
                long_time,
                short_date,
                long_date,
                day_of_week,
            ] = rich::date_format(format).expect("validated rich date format");
            tl::types::TextDate {
                relative,
                short_time,
                long_time,
                short_date,
                long_date,
                day_of_week,
                text: text(child),
                date: *unix_time,
            }
            .into()
        }
        T::Mention { text: child, user } => tl::types::TextMentionName {
            text: text(child),
            user_id: user.0,
        }
        .into(),
        T::Emoji {
            document_id,
            alternative,
        } => tl::types::TextCustomEmoji {
            document_id: *document_id,
            alt: alternative.clone(),
        }
        .into(),
        T::Math(source) => tl::types::TextMath {
            source: source.clone(),
        }
        .into(),
        T::Anchor(name) => tl::types::TextAnchor {
            name: name.clone(),
            text: tl::types::TextEmpty {}.into(),
        }
        .into(),
        T::Reference { name, text: child } => tl::types::TextAnchor {
            name: name.clone(),
            text: text(child),
        }
        .into(),
        T::Link {
            text: child,
            target,
        } => {
            let text = text(child);
            match target {
                Link::Url(url) => tl::types::TextUrl {
                    text,
                    url: url.clone(),
                    webpage_id: 0,
                }
                .into(),
                Link::Email(email) => tl::types::TextEmail {
                    text,
                    email: email.clone(),
                }
                .into(),
                Link::Phone(phone) => tl::types::TextPhone {
                    text,
                    phone: phone.clone(),
                }
                .into(),
                Link::Anchor(name) | Link::Reference(name) => {
                    let fragment: String =
                        url::form_urlencoded::byte_serialize(name.as_bytes()).collect();
                    tl::types::TextUrl {
                        text,
                        url: format!("#{}", fragment.replace('+', "%20")),
                        webpage_id: 0,
                    }
                    .into()
                }
            }
        }
        T::Button(button) => tl::types::TextButton {
            text: text(&button.text),
            r#type: button_action(&button.action),
            style: button_style(button.style),
        }
        .into(),
    }
}
fn caption(value: &Caption) -> tl::enums::PageCaption {
    tl::types::PageCaption {
        text: text(&value.text),
        credit: text(&value.credit),
    }
    .into()
}
fn blocks(
    values: &[Block],
    message: &RichMessage,
    references: &BTreeMap<String, MediaReference>,
) -> Vec<tl::enums::PageBlock> {
    values
        .iter()
        .map(|value| match value {
            Block::Paragraph(value) => tl::types::PageBlockParagraph { text: text(value) }.into(),
            Block::Heading { size, text: value } => {
                let text = text(value);
                match size {
                    1 => tl::types::PageBlockHeading1 { text }.into(),
                    2 => tl::types::PageBlockHeading2 { text }.into(),
                    3 => tl::types::PageBlockHeading3 { text }.into(),
                    4 => tl::types::PageBlockHeading4 { text }.into(),
                    5 => tl::types::PageBlockHeading5 { text }.into(),
                    _ => tl::types::PageBlockHeading6 { text }.into(),
                }
            }
            Block::Pre {
                text: value,
                language,
            } => tl::types::PageBlockPreformatted {
                text: text(value),
                language: language.clone(),
            }
            .into(),
            Block::Footer(value) => tl::types::PageBlockFooter { text: text(value) }.into(),
            Block::Divider => tl::types::PageBlockDivider {}.into(),
            Block::Math(source) => tl::types::PageBlockMath {
                source: source.clone(),
            }
            .into(),
            Block::Anchor(name) => tl::types::PageBlockAnchor { name: name.clone() }.into(),
            Block::Thinking(value) => tl::types::PageBlockThinking { text: text(value) }.into(),
            Block::List(items) => {
                if items
                    .iter()
                    .any(|item| item.value.is_some() || item.numbering.is_some())
                {
                    tl::types::PageBlockOrderedList {
                        reversed: false,
                        start: None,
                        r#type: None,
                        items: items
                            .iter()
                            .map(|item| {
                                tl::types::PageListOrderedItemBlocks {
                                    checkbox: item.checkbox.is_some(),
                                    checked: item.checkbox == Some(true),
                                    num: None,
                                    blocks: blocks(&item.blocks, message, references),
                                    value: item.value,
                                    r#type: item.numbering.map(|n| n.as_str().into()),
                                }
                                .into()
                            })
                            .collect(),
                    }
                    .into()
                } else {
                    tl::types::PageBlockList {
                        items: items
                            .iter()
                            .map(|item| {
                                tl::types::PageListItemBlocks {
                                    checkbox: item.checkbox.is_some(),
                                    checked: item.checkbox == Some(true),
                                    blocks: blocks(&item.blocks, message, references),
                                }
                                .into()
                            })
                            .collect(),
                    }
                    .into()
                }
            }
            Block::Quote {
                blocks: children,
                credit,
            } => tl::types::PageBlockBlockquoteBlocks {
                blocks: blocks(children, message, references),
                caption: text(credit),
            }
            .into(),
            Block::ExpandableQuote { blocks, credit } => {
                let [Block::Paragraph(value)] = blocks.as_slice() else {
                    unreachable!("checked native expandable blockquote");
                };
                tl::types::PageBlockBlockquote {
                    collapsed: true,
                    text: text(value),
                    caption: text(credit),
                }
                .into()
            }
            Block::PullQuote {
                text: value,
                credit,
            } => tl::types::PageBlockPullquote {
                text: text(value),
                caption: text(credit),
            }
            .into(),
            Block::Collage {
                blocks: children,
                caption: cap,
            } => tl::types::PageBlockCollage {
                items: blocks(children, message, references),
                caption: caption(cap),
            }
            .into(),
            Block::Slideshow {
                blocks: children,
                caption: cap,
            } => tl::types::PageBlockSlideshow {
                items: blocks(children, message, references),
                caption: caption(cap),
            }
            .into(),
            Block::Table {
                cells,
                caption: title,
                bordered,
                striped,
                compact,
            } => tl::types::PageBlockTable {
                bordered: *bordered,
                striped: *striped,
                compact: *compact,
                title: text(title),
                rows: cells
                    .iter()
                    .map(|row| {
                        tl::types::PageTableRow {
                            cells: row
                                .iter()
                                .map(|cell| {
                                    tl::types::PageTableCell {
                                        header: cell.header,
                                        align_center: cell.align == Align::Center,
                                        align_right: cell.align == Align::Right,
                                        valign_middle: cell.vertical_align == VerticalAlign::Middle,
                                        valign_bottom: cell.vertical_align == VerticalAlign::Bottom,
                                        text: cell.text.as_ref().map(text),
                                        colspan: (cell.colspan != 1).then_some(cell.colspan.into()),
                                        rowspan: (cell.rowspan != 1).then_some(cell.rowspan.into()),
                                    }
                                    .into()
                                })
                                .collect(),
                        }
                        .into()
                    })
                    .collect(),
            }
            .into(),
            Block::Details {
                summary,
                blocks: children,
                open,
            } => tl::types::PageBlockDetails {
                open: *open,
                title: text(summary),
                blocks: blocks(children, message, references),
            }
            .into(),
            Block::Map {
                latitude,
                longitude,
                zoom,
                width,
                height,
                caption: cap,
            } => tl::types::InputPageBlockMap {
                geo: tl::types::InputGeoPoint {
                    lat: *latitude,
                    long: *longitude,
                    accuracy_radius: None,
                }
                .into(),
                zoom: (*zoom).into(),
                w: (*width).into(),
                h: (*height).into(),
                caption: caption(cap),
            }
            .into(),
            Block::Buttons { buttons, align } => tl::types::PageBlockButtonRow {
                align_left: *align == Align::Left,
                align_center: *align == Align::Center,
                align_right: *align == Align::Right,
                buttons: buttons
                    .iter()
                    .map(|b| {
                        tl::types::PageButton {
                            text: text(&b.text),
                            r#type: button_action(&b.action),
                            style: button_style(b.style),
                        }
                        .into()
                    })
                    .collect(),
            }
            .into(),
            Block::Media { id, caption: cap } => {
                // Validation and catalog lowering have checked the media and its reference.
                let reference = &references[id];
                let media = &message.media[id];
                match media.kind {
                    MediaKind::Photo => tl::types::PageBlockPhoto {
                        spoiler: media.spoiler,
                        photo_id: reference.id,
                        caption: caption(cap),
                        url: None,
                        webpage_id: None,
                    }
                    .into(),
                    MediaKind::Video | MediaKind::Animation => tl::types::PageBlockVideo {
                        autoplay: media.kind == MediaKind::Animation,
                        r#loop: media.kind == MediaKind::Animation,
                        spoiler: media.spoiler,
                        video_id: reference.id,
                        caption: caption(cap),
                    }
                    .into(),
                    MediaKind::Audio | MediaKind::Voice => tl::types::PageBlockAudio {
                        audio_id: reference.id,
                        caption: caption(cap),
                    }
                    .into(),
                    _ => tl::types::PageBlockDocument {
                        document_id: reference.id,
                        caption: caption(cap),
                    }
                    .into(),
                }
            }
        })
        .collect()
}

/// Build a native request from validated content and resolved attachment/user identities.
/// An existing native media source must resolve to the same resource ID; refreshed
/// file references and access hashes for that resource are accepted.
pub fn input(
    scope: &Scope,
    message: &RichMessage,
    draft: bool,
    references: &BTreeMap<String, MediaReference>,
    users: &BTreeMap<UserId, tl::enums::InputUser>,
) -> Result<tl::enums::InputRichMessage, TransportError> {
    inspect(scope, message, Context::message(draft))?.input(references, users)
}

fn lower(
    scope: &Scope,
    message: &RichMessage,
    references: &BTreeMap<String, MediaReference>,
    users: Vec<tl::enums::InputUser>,
) -> Result<tl::enums::InputRichMessage, TransportError> {
    let attachments = message.media.iter().map(|(name, asset)| {
        let reference = references
            .get(name)
            .ok_or_else(|| TransportError::Invalid("unresolved rich media".into()))?;
        if reference.bot != scope.bot
            || reference.kind != asset.kind
            || reference.id == 0
            || reference.file_reference.is_empty()
            || matches!(&asset.source, MediaSource::Reference(source) if source.id != reference.id)
        {
            return Err(TransportError::Invalid(
                "rich media reference does not match its attachment".into(),
            ));
        }
        Ok((name, reference))
    });
    let rtl = message.right_to_left;
    let noautolink = message.skip_entity_detection;
    Ok(match &message.body {
        Body::Blocks(children) => {
            let mut photos = Vec::new();
            let mut documents = Vec::new();
            for attachment in attachments {
                let (_, reference) = attachment?;
                if reference.kind == MediaKind::Photo {
                    photos.push(media::photo(reference));
                } else {
                    documents.push(media::document(reference));
                }
            }
            tl::types::InputRichMessage {
                rtl,
                noautolink,
                blocks: blocks(children, message, references),
                photos: (!photos.is_empty()).then_some(photos),
                documents: (!documents.is_empty()).then_some(documents),
                users: (!users.is_empty()).then_some(users),
            }
            .into()
        }
        Body::Html(source) | Body::Markdown(source) => {
            let files = attachments
                .map(|attachment| {
                    let (name, reference) = attachment?;
                    Ok(if reference.kind == MediaKind::Photo {
                        tl::types::InputRichFilePhoto {
                            id: name.clone(),
                            photo: media::photo(reference),
                        }
                        .into()
                    } else {
                        tl::types::InputRichFileDocument {
                            id: name.clone(),
                            document: media::document(reference),
                        }
                        .into()
                    })
                })
                .collect::<Result<Vec<_>, TransportError>>()?;
            let files = (!files.is_empty()).then_some(files);
            if matches!(message.body, Body::Html(_)) {
                tl::types::InputRichMessageHtml {
                    rtl,
                    noautolink,
                    html: source.clone(),
                    files,
                }
                .into()
            } else {
                tl::types::InputRichMessageMarkdown {
                    rtl,
                    noautolink,
                    markdown: source.clone(),
                    files,
                }
                .into()
            }
        }
    })
}

impl GrammersTransport {
    pub(super) async fn rich_input(
        &self,
        scope: &Scope,
        message: &RichMessage,
        progress: &mut crate::transfer::upload::Batch,
    ) -> Result<tl::enums::InputRichMessage, TransportError> {
        self.rich_input_with_references(scope, message, progress)
            .await
            .map(|(input, _)| input)
    }
    pub(super) async fn rich_input_with_references(
        &self,
        scope: &Scope,
        message: &RichMessage,
        progress: &mut crate::transfer::upload::Batch,
    ) -> Result<
        (
            tl::enums::InputRichMessage,
            BTreeMap<String, MediaReference>,
        ),
        TransportError,
    > {
        inspect(scope, message, Context::Message)?
            .prepare(self, progress)
            .await
    }
}

impl Validated<'_> {
    pub(super) fn input(
        self,
        references: &BTreeMap<String, MediaReference>,
        users: &BTreeMap<UserId, tl::enums::InputUser>,
    ) -> Result<tl::enums::InputRichMessage, TransportError> {
        let users = self
            .mentions
            .into_iter()
            .map(|user| {
                users
                    .get(&user)
                    .filter(|input| super::mapping::matches_user(input, user))
                    .cloned()
                    .ok_or_else(|| {
                        TransportError::Invalid(
                            "rich mention lacks a matching resolved user".into(),
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        lower(self.scope, self.message, references, users)
    }

    pub(super) async fn prepare(
        self,
        transport: &GrammersTransport,
        progress: &mut crate::transfer::upload::Batch,
    ) -> Result<
        (
            tl::enums::InputRichMessage,
            BTreeMap<String, MediaReference>,
        ),
        TransportError,
    > {
        let mut users = Vec::with_capacity(self.mentions.len());
        for user in self.mentions {
            let peer = transport.resolver.resolve(Peer::User(user.0)).await?;
            users.push(super::mapping::input_user(peer, user)?);
        }
        let mut references = BTreeMap::new();
        for (name, media) in &self.message.media {
            let reference = if let MediaSource::Reference(reference) = &media.source {
                reference.clone()
            } else {
                transport
                    .reusable_media(
                        self.scope,
                        media,
                        progress,
                        super::media::UploadSlot::named(name),
                    )
                    .await?
            };
            references.insert(name.clone(), reference);
        }
        Ok((
            lower(self.scope, self.message, &references, users)?,
            references,
        ))
    }
}
