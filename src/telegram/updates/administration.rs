use super::{peer, tl};
use crate::{
    administration::*,
    event::Event,
    model::{BotId, Peer, Target, UserId},
};

type Result<T> = std::result::Result<T, Error>;
fn number<T: TryFrom<i32>>(value: i32) -> Result<T> {
    value.try_into().map_err(|_| Error)
}

pub(super) fn update(
    value: &tl::enums::Update,
    bot: BotId,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    parse(value, bot).ok().map(|(chat, actor, event)| {
        (
            Some(Target::Chat {
                peer: chat,
                thread: None,
                business_connection: None,
                direct_topic: None,
                native_topic: None,
            }),
            Some(actor),
            event,
        )
    })
}

fn parse(value: &tl::enums::Update, bot: BotId) -> Result<(Peer, UserId, Event)> {
    let change = match value {
        tl::enums::Update::BotStopped(v) => MembershipChange {
            chat: Peer::User(v.user_id),
            actor: UserId(v.user_id),
            user: UserId(bot.0),
            date: number(v.date)?,
            affects_bot: true,
            transition: Transition::BotStopped { stopped: v.stopped },
            invite: None,
        },
        tl::enums::Update::ChatParticipant(v) => MembershipChange {
            chat: Peer::Group(v.chat_id),
            actor: UserId(v.actor_id),
            user: UserId(v.user_id),
            date: number(v.date)?,
            affects_bot: v.user_id == bot.0,
            transition: Transition::Basic {
                before: v.prev_participant.as_ref().map(basic).transpose()?,
                after: v.new_participant.as_ref().map(basic).transpose()?,
            },
            invite: v.invite.as_ref().map(invite).transpose()?,
        },
        tl::enums::Update::ChannelParticipant(v) => MembershipChange {
            chat: Peer::Channel(v.channel_id),
            actor: UserId(v.actor_id),
            user: UserId(v.user_id),
            date: number(v.date)?,
            affects_bot: v.user_id == bot.0,
            transition: Transition::Channel {
                before: v.prev_participant.as_ref().map(channel).transpose()?,
                after: v.new_participant.as_ref().map(channel).transpose()?,
                via_chatlist: v.via_chatlist,
            },
            invite: v.invite.as_ref().map(invite).transpose()?,
        },
        tl::enums::Update::BotChatInviteRequester(v) => {
            let request = JoinRequest {
                chat: peer(&v.peer),
                user: UserId(v.user_id),
                date: number(v.date)?,
                bio: Some(v.about.clone()),
                invite: Some(invite(&v.invite)?),
                details: JoinRequestDetails::Mtproto,
                query_id: v.query_id.map(Into::into),
            };
            request.validate()?;
            return Ok((
                request.chat,
                request.user,
                Event::JoinRequest {
                    request: Box::new(request),
                },
            ));
        }
        _ => return Err(Error),
    };
    change.validate()?;
    Ok((
        change.chat,
        change.actor,
        Event::MembershipChanged {
            change: Box::new(change),
        },
    ))
}

pub(crate) fn basic(value: &tl::enums::ChatParticipant) -> Result<BasicMember> {
    use tl::enums::ChatParticipant as P;
    let (user, rank, role) = match value {
        P::Creator(v) => (v.user_id, &v.rank, BasicRole::Creator),
        P::Participant(v) => (
            v.user_id,
            &v.rank,
            BasicRole::Member {
                inviter: UserId(v.inviter_id),
                date: number(v.date)?,
            },
        ),
        P::Admin(v) => (
            v.user_id,
            &v.rank,
            BasicRole::Administrator {
                inviter: UserId(v.inviter_id),
                date: number(v.date)?,
            },
        ),
    };
    Ok(BasicMember {
        user: UserId(user),
        rank: rank.clone(),
        role,
    })
}

pub(crate) fn channel(value: &tl::enums::ChannelParticipant) -> Result<ChannelMember> {
    use tl::enums::ChannelParticipant as P;
    let (identity, rank, role) = match value {
        P::Participant(v) => (
            Peer::User(v.user_id),
            v.rank.clone(),
            ChannelRole::Member {
                date: number(v.date)?,
                subscription_until: v.subscription_until_date.map(number).transpose()?,
            },
        ),
        P::ParticipantSelf(v) => (
            Peer::User(v.user_id),
            v.rank.clone(),
            ChannelRole::SelfMember {
                via_request: v.via_request,
                inviter: UserId(v.inviter_id),
                date: number(v.date)?,
                subscription_until: v.subscription_until_date.map(number).transpose()?,
            },
        ),
        P::Creator(v) => (
            Peer::User(v.user_id),
            v.rank.clone(),
            ChannelRole::Creator {
                rights: admin(&v.admin_rights),
            },
        ),
        P::Admin(v) => (
            Peer::User(v.user_id),
            v.rank.clone(),
            ChannelRole::Administrator {
                can_edit: v.can_edit,
                is_self: v.is_self,
                inviter: v.inviter_id.map(UserId),
                promoted_by: UserId(v.promoted_by),
                date: number(v.date)?,
                rights: admin(&v.admin_rights),
            },
        ),
        P::Banned(v) => (
            peer(&v.peer),
            v.rank.clone(),
            ChannelRole::Banned {
                left: v.left,
                kicked_by: UserId(v.kicked_by),
                date: number(v.date)?,
                rights: banned(&v.banned_rights)?,
            },
        ),
        P::Left(v) => (peer(&v.peer), None, ChannelRole::Left),
    };
    Ok(ChannelMember {
        peer: identity,
        rank,
        role,
    })
}

pub(super) fn admin(value: &tl::enums::ChatAdminRights) -> NativeAdministratorRights {
    let tl::enums::ChatAdminRights::Rights(v) = value;
    NativeAdministratorRights {
        change_info: v.change_info,
        post_messages: v.post_messages,
        edit_messages: v.edit_messages,
        delete_messages: v.delete_messages,
        ban_users: v.ban_users,
        invite_users: v.invite_users,
        pin_messages: v.pin_messages,
        add_admins: v.add_admins,
        anonymous: v.anonymous,
        manage_call: v.manage_call,
        other: v.other,
        manage_topics: v.manage_topics,
        post_stories: v.post_stories,
        edit_stories: v.edit_stories,
        delete_stories: v.delete_stories,
        manage_direct_messages: v.manage_direct_messages,
        manage_ranks: v.manage_ranks,
        manage_linked_peers: v.manage_linked_peers,
        manage_welcome_messages: v.manage_welcome_messages,
    }
}
fn banned(value: &tl::enums::ChatBannedRights) -> Result<NativeRestrictions> {
    let tl::enums::ChatBannedRights::Rights(v) = value;
    Ok(NativeRestrictions {
        view_messages: v.view_messages,
        send_messages: v.send_messages,
        send_media: v.send_media,
        send_stickers: v.send_stickers,
        send_gifs: v.send_gifs,
        send_games: v.send_games,
        send_inline: v.send_inline,
        embed_links: v.embed_links,
        send_polls: v.send_polls,
        change_info: v.change_info,
        invite_users: v.invite_users,
        pin_messages: v.pin_messages,
        manage_topics: v.manage_topics,
        send_photos: v.send_photos,
        send_videos: v.send_videos,
        send_roundvideos: v.send_roundvideos,
        send_audios: v.send_audios,
        send_voices: v.send_voices,
        send_docs: v.send_docs,
        send_plain: v.send_plain,
        edit_rank: v.edit_rank,
        send_reactions: v.send_reactions,
        manage_linked_peers: v.manage_linked_peers,
        until_date: number(v.until_date)?,
    })
}

pub(crate) fn invite(value: &tl::enums::ExportedChatInvite) -> Result<Invite> {
    let tl::enums::ExportedChatInvite::ChatInviteExported(v) = value else {
        return Ok(Invite::PublicJoinRequests);
    };
    Ok(Invite::Mtproto(NativeInvite {
        link: v.link.clone(),
        creator: UserId(v.admin_id),
        date: number(v.date)?,
        revoked: v.revoked,
        permanent: v.permanent,
        request_needed: v.request_needed,
        start_date: v.start_date.map(number).transpose()?,
        expire_date: v.expire_date.map(number).transpose()?,
        usage_limit: v.usage_limit.map(number).transpose()?,
        usage: v.usage.map(number).transpose()?,
        requested: v.requested.map(number).transpose()?,
        subscription_expired: v.subscription_expired.map(number).transpose()?,
        title: v.title.clone(),
        subscription: v
            .subscription_pricing
            .as_ref()
            .map(|value| {
                let tl::enums::StarsSubscriptionPricing::Pricing(v) = value;
                Ok(SubscriptionPrice {
                    period: number(v.period)?,
                    stars: v.amount.try_into().map_err(|_| Error)?,
                })
            })
            .transpose()?,
    }))
}
