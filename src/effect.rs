//! Commonly observed animated message effect IDs, from the [published observation catalog].
//!
//! This is not an authoritative allowlist or a guarantee of eligibility. Telegram's
//! [effect discovery] uses `availableEffect.id` from the user-only
//! [`messages.getAvailableEffects`] method. Bots can send these or any other
//! nonzero signed effect ID in methods and chats that support effects.
//!
//! [published observation catalog]: https://gist.github.com/wiz0u/2a6d40c8f635687be363d72251a264da
//! [effect discovery]: https://core.telegram.org/api/effects
//! [`messages.getAvailableEffects`]: https://core.telegram.org/method/messages.getAvailableEffects

pub const THUMBS_UP: i64 = 5_107_584_321_108_051_014;
pub const THUMBS_DOWN: i64 = 5_104_858_069_142_078_462;
pub const HEART: i64 = 5_159_385_139_981_059_251;
pub const FIRE: i64 = 5_104_841_245_755_180_586;
pub const PARTY_POPPER: i64 = 5_046_509_860_389_126_442;
pub const PILE_OF_POO: i64 = 5_046_589_136_895_476_101;
