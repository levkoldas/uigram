//! Route callbacks attached to messages posted from inline results.

use super::{ResultItem, invalid};
use crate::{
    model::{BotId, ButtonAction, Keyboard, UserId},
    receipt::Protocol,
    store::OperationId,
    transport::TransportError,
};
#[cfg(feature = "security")]
use crate::{
    model::{Scope, Target},
    security::OfferToken,
    time::Clock,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pub route: u16,
    pub argument: u64,
}
impl std::fmt::Debug for Action {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InlineAction")
            .field("route", &self.route)
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub row: u16,
    pub column: u16,
    pub action: Action,
}

// The borrowed signing template and owned catalog entry must serialize identically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Metadata<V = String, B = Vec<Binding>> {
    pub id: OperationId,
    pub owner: Option<UserId>,
    pub viewport: V,
    pub expires_at: u32,
    pub bindings: B,
}
#[cfg(feature = "security")]
impl Metadata<&str, &[Binding]> {
    pub(super) fn into_owned(self) -> Metadata {
        Metadata {
            id: self.id,
            owner: self.owner,
            viewport: self.viewport.to_owned(),
            expires_at: self.expires_at,
            bindings: self.bindings.to_vec(),
        }
    }
}
impl<V: AsRef<str>, B: AsRef<[Binding]>> Metadata<V, B> {
    pub(super) fn validate(&self, result: &ResultItem) -> Result<(), TransportError> {
        let viewport = self.viewport.as_ref();
        let bindings = self.bindings.as_ref();
        if self.id.0.is_nil()
            || self.owner.is_some_and(|owner| owner.0 <= 0)
            || viewport.is_empty()
            || viewport.len() > 128
            || self.expires_at == 0
            || bindings.is_empty()
            || bindings.len() > crate::keyboard::MAX_BUTTONS
        {
            return Err(invalid("invalid inline callback registration"));
        }
        let Keyboard::Inline { rows, .. } = &result.message.keyboard else {
            return Err(invalid("inline recovery requires inline buttons"));
        };
        let mut positions = std::collections::BTreeSet::new();
        for binding in bindings {
            if !positions.insert((binding.row, binding.column))
                || !rows
                    .get(usize::from(binding.row))
                    .and_then(|row| row.get(usize::from(binding.column)))
                    .is_some_and(|button| matches!(button.action, ButtonAction::Callback(_)))
            {
                return Err(invalid(
                    "inline recovery binding does not identify a unique callback button",
                ));
            }
        }
        Ok(())
    }
}

/// Persist/reuse the signed offer as immutable intent. Use a new ID when changing
/// content, bindings, action ownership, expiry or signing key. The actual inline message
/// target is unknown until Telegram reports a callback or chosen result.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub id: OperationId,
    pub bot: BotId,
    /// Who may use these actions. Independent of the answer/preparation audience.
    pub owner: Option<UserId>,
    pub protocol: Protocol,
    pub viewport: String,
    pub result: ResultItem,
    pub bindings: Vec<Binding>,
    pub expires_at: u32,
}
impl std::fmt::Debug for Offer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InlineOffer")
            .field("id", &self.id)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}
impl Offer {
    pub(super) fn metadata(&self) -> Metadata<&str, &[Binding]> {
        Metadata {
            id: self.id,
            owner: self.owner,
            viewport: &self.viewport,
            expires_at: self.expires_at,
            bindings: &self.bindings,
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        self.validate_definition(&self.metadata())?;
        self.result.validate_dates_at(crate::text::unix_now())
    }

    fn validate_definition(
        &self,
        metadata: &Metadata<&str, &[Binding]>,
    ) -> Result<usize, TransportError> {
        if self.bot.0 <= 0 || self.owner.is_some_and(|owner| owner.0 <= 0) {
            return Err(invalid("invalid inline callback bot or owner"));
        }
        let size = self.result.validated_size(self.bot)?;
        self.result.validate_widget_protocol(self.protocol)?;
        metadata.validate(&self.result)?;
        Ok(size)
    }
    #[cfg(feature = "security")]
    fn signing_scope(
        &self,
        template: &ResultItem,
        metadata: &Metadata<&str, &[Binding]>,
    ) -> Result<Scope, TransportError> {
        let digest = crate::codec::json_digest(
            &(self.protocol, template, metadata),
            super::MAX_INLINE_JSON_BYTES,
        )
        .map_err(|_| invalid("inline recovery registration exceeds bounds"))?;
        Ok(Scope {
            bot: self.bot,
            owner: self.owner,
            viewport: self.viewport.clone(),
            target: Target::Inline {
                id: crate::codec::prefixed_hex("uigram:inline-offer:", &digest),
            },
        })
    }
    #[cfg(feature = "security")]
    pub fn sign(
        mut self,
        codec: &crate::security::CallbackCodec,
    ) -> Result<Self, super::catalog::Error> {
        self.validate_definition(&self.metadata())?;
        mask_bound_buttons(&mut self.result, &self.bindings);
        let scope = self.signing_scope(&self.result, &self.metadata())?;
        let signer = codec.sign_offer(&scope)?;
        let Keyboard::Inline { rows, .. } = &mut self.result.message.keyboard else {
            unreachable!()
        };
        for (index, binding) in self.bindings.iter().enumerate() {
            let token = signer.encode(self.id.0, index as u16, self.expires_at);
            rows[usize::from(binding.row)][usize::from(binding.column)].action =
                ButtonAction::Callback(token.into());
        }
        // Signing only replaced validated callback payloads with fixed-size
        // ASCII tokens. Recheck the resulting encoded size, not the unchanged fields.
        self.result.serialized_size()?;
        self.result.validate_dates_at(crate::text::unix_now())?;
        Ok(self)
    }
    #[cfg(feature = "security")]
    pub(super) fn verify(
        &mut self,
        codec: &crate::security::CallbackCodec,
        token: &OfferToken<'_>,
        actor: UserId,
        now: impl FnOnce() -> u64,
    ) -> Result<Action, super::catalog::Error> {
        // Catalog lookup already checked the stored result's definition, size
        // and callback bindings. Only the signed template needs encoding here.
        // Mask the owned row in place, then restore its exact signed buttons
        // even if computing the scope failed. No result-body clone is needed.
        let mut originals = Vec::with_capacity(self.bindings.len());
        visit_bound_buttons(&mut self.result, &self.bindings, |data| {
            originals.push(std::mem::replace(data, masked_button()));
        });
        let scope = self.signing_scope(&self.result, &self.metadata());
        let mut originals = originals.into_iter();
        visit_bound_buttons(&mut self.result, &self.bindings, |data| {
            *data = originals.next().expect("one payload per binding");
        });
        let claims = codec
            .offer_mac(&scope?, token.key_id())?
            .verify(token, actor, now())?;
        if claims.0 != self.id.0 || claims.2 != self.expires_at {
            return Err(crate::security::VerificationError::Authentication.into());
        }
        let index = usize::from(claims.1);
        let binding = self
            .bindings
            .get(index)
            .ok_or(crate::security::VerificationError::Authentication)?;
        let Keyboard::Inline { rows, .. } = &self.result.message.keyboard else {
            unreachable!()
        };
        let ButtonAction::Callback(stored) =
            &rows[usize::from(binding.row)][usize::from(binding.column)].action
        else {
            unreachable!()
        };
        if stored.as_ref() != token.encoded() {
            return Err(crate::security::VerificationError::Authentication.into());
        }
        Ok(binding.action)
    }
    #[cfg(feature = "security")]
    pub(super) fn verify_registration(
        &self,
        codec: &crate::security::CallbackCodec,
        now: impl FnOnce() -> u64,
    ) -> Result<usize, super::catalog::Error> {
        let metadata = self.metadata();
        let size = self.validate_definition(&metadata)?;
        let mut template = self.result.clone();
        mask_bound_buttons(&mut template, &self.bindings);
        let scope = self.signing_scope(&template, &metadata)?;
        self.result.validate_dates_at(crate::text::unix_now())?;
        let Keyboard::Inline { rows, .. } = &self.result.message.keyboard else {
            unreachable!()
        };
        // An offer is the output of one signing operation. A verification key
        // ring can accept an old offer as a whole, but cannot combine signatures.
        let mut verifier = None;
        let actor = self.owner.unwrap_or(UserId(1));
        let now = now();
        for (index, binding) in self.bindings.iter().enumerate() {
            let ButtonAction::Callback(token) =
                &rows[usize::from(binding.row)][usize::from(binding.column)].action
            else {
                unreachable!()
            };
            let token = OfferToken::decode(token)?;
            if verifier.is_none() {
                verifier = Some(codec.offer_mac(&scope, token.key_id())?);
            }
            let (id, signed_index, expires_at) = verifier
                .as_ref()
                .expect("initialized from first offer token")
                .verify(&token, actor, now)?;
            if id != self.id.0
                || usize::from(signed_index) != index
                || expires_at != self.expires_at
            {
                return Err(crate::security::VerificationError::Authentication.into());
            }
        }
        Ok(size)
    }
}

#[cfg(feature = "security")]
fn mask_bound_buttons(result: &mut ResultItem, bindings: &[Binding]) {
    visit_bound_buttons(result, bindings, |data| *data = masked_button());
}

#[cfg(feature = "security")]
fn masked_button() -> bytes::Bytes {
    // Remove only the bound token bytes to avoid a circular signature.
    bytes::Bytes::from_static(b"uigram:inline-offer")
}

#[cfg(feature = "security")]
fn visit_bound_buttons(
    result: &mut ResultItem,
    bindings: &[Binding],
    mut visit: impl FnMut(&mut bytes::Bytes),
) {
    let Keyboard::Inline { rows, .. } = &mut result.message.keyboard else {
        unreachable!()
    };
    for binding in bindings {
        let ButtonAction::Callback(data) =
            &mut rows[usize::from(binding.row)][usize::from(binding.column)].action
        else {
            unreachable!()
        };
        visit(data);
    }
}

/// Authenticated offered action associated with Telegram's actual callback source.
/// This does not attest the message's current body or authorize business effects.
#[cfg(feature = "security")]
pub struct Callback {
    pub(super) envelope: crate::event::Envelope,
    pub(super) offer: Offer,
    pub(super) action: Action,
    pub(super) clock: Clock,
}
#[cfg(feature = "security")]
impl Callback {
    pub fn envelope(&self) -> &crate::event::Envelope {
        &self.envelope
    }
    pub fn into_envelope(self) -> crate::event::Envelope {
        self.envelope
    }
    pub fn action(&self) -> Action {
        self.action
    }
    pub fn offer(&self) -> &Offer {
        &self.offer
    }
    /// Authorize the exact resolved target first. A first edit establishes the
    /// supplied screen; it does not assume the offered result is still current.
    /// Uses the catalog clock that authenticated the callback to fence new
    /// intent writes. If the edit is already journaled, use `Engine::recover`.
    pub async fn establish(
        &self,
        engine: &crate::engine::Engine,
        screen: crate::model::Screen,
        expected_revision: u64,
        fence: Option<crate::inbox::EventFence>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<crate::store::State, super::catalog::Error> {
        use crate::{engine::EngineError, security::VerificationError};
        let cutoff = self
            .clock
            .instant_at_ms(u64::from(self.offer.expires_at) * 1_000)
            .ok_or(VerificationError::Invalid)?;
        if tokio::time::Instant::now() >= cutoff {
            return Err(VerificationError::Expired.into());
        }
        engine
            .establish_inline_before(
                &self.envelope.scope,
                screen,
                expected_revision,
                fence,
                Some(cutoff),
                cancel,
            )
            .await
            .map_err(|error| match error {
                EngineError::ProposalExpired => VerificationError::Expired.into(),
                other => other.into(),
            })
    }
}
#[cfg(feature = "security")]
impl std::fmt::Debug for Callback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InlineCallback")
            .field("action", &self.action)
            .finish_non_exhaustive()
    }
}
