//! Authenticated, scope-bound callbacks and Telegram Mini App init-data validation.
use crate::model::{BotId, Scope, UserId};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{SignatureError, VerifyingKey};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::{
    borrow::Cow,
    collections::{BTreeMap, btree_map::Entry},
    fmt::Write as _,
    io,
    sync::LazyLock,
};
use thiserror::Error;

type HmacSha256 = Hmac<Sha256>;
const PAYLOAD: usize = 24;
const TAG: usize = 16;
const TOKEN_BYTES: usize = PAYLOAD + TAG;
const TOKEN_LEN: usize = 54;
const CALLBACK_DOMAIN: &[u8] = b"uigram/callback\0";
const OFFER_DOMAIN: &[u8] = b"uigram/inline-offer\0";
const WEB_APP_DATA: &str = "WebAppData";

fn hmac_key(key: &[u8]) -> HmacSha256 {
    HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length")
}

// Compact JSON emits many small writes. Batch the common scope in one HMAC
// update without allocating, and stream larger scopes without imposing a new
// limit on their serialized size.
struct MacWriter<'a> {
    mac: &'a mut HmacSha256,
    buf: [u8; 256],
    len: usize,
}

impl MacWriter<'_> {
    fn push(&mut self, bytes: &[u8]) {
        if bytes.len() > self.buf.len() - self.len {
            self.drain();
        }
        if bytes.len() >= self.buf.len() {
            self.mac.update(bytes);
        } else {
            let end = self.len + bytes.len();
            self.buf[self.len..end].copy_from_slice(bytes);
            self.len = end;
        }
    }

    fn drain(&mut self) {
        if self.len != 0 {
            self.mac.update(&self.buf[..self.len]);
            self.len = 0;
        }
    }
}

impl io::Write for MacWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.push(bytes);
        Ok(bytes.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.push(bytes);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.drain();
        Ok(())
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum VerificationError {
    #[error("invalid token or initialization data")]
    Invalid,
    #[error("authentication failed")]
    Authentication,
    #[error("token has expired or is from the future")]
    Expired,
    #[error("callback belongs to another user")]
    Owner,
    #[error("callback belongs to an earlier screen generation")]
    Stale,
    #[error("unknown signing key")]
    Key,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallbackClaims {
    pub route: u16,
    pub argument: u64,
    pub generation: u64,
    /// Unix timestamp. The compact format supports dates up to 2106.
    pub expires_at: u32,
}

/// Deliberately has no Debug implementation. Use a randomly generated 32-byte key.
pub struct CallbackCodec {
    active: u8,
    keys: BTreeMap<u8, HmacSha256>,
}

impl CallbackCodec {
    pub fn new(active: u8, key: [u8; 32]) -> Self {
        Self {
            active,
            keys: BTreeMap::from([(active, hmac_key(&key))]),
        }
    }
    pub fn add_verification_key(&mut self, id: u8, key: [u8; 32]) -> Result<(), VerificationError> {
        match self.keys.entry(id) {
            Entry::Vacant(slot) => {
                slot.insert(hmac_key(&key));
                Ok(())
            }
            Entry::Occupied(_) => Err(VerificationError::Key),
        }
    }
    fn scope_mac(
        &self,
        key_id: u8,
        scope: &Scope,
        domain: &[u8],
    ) -> Result<HmacSha256, VerificationError> {
        scope.validate().map_err(|_| VerificationError::Invalid)?;
        let mut mac = self
            .keys
            .get(&key_id)
            .ok_or(VerificationError::Key)?
            .clone();
        let mut writer = MacWriter {
            mac: &mut mac,
            buf: [0; 256],
            len: 0,
        };
        writer.push(domain);
        // Use the same compact JSON as Scope::storage_key; it is part of both
        // token formats and binds every scope field.
        serde_json::to_writer(&mut writer, scope).map_err(|_| VerificationError::Invalid)?;
        writer.push(&[0]);
        writer.drain();
        Ok(mac)
    }
    fn encode_token(mut mac: HmacSha256, key_id: u8, mut bytes: [u8; TOKEN_BYTES]) -> String {
        bytes[1] = key_id;
        mac.update(&bytes[..PAYLOAD]);
        let tag = mac.finalize().into_bytes();
        bytes[PAYLOAD..].copy_from_slice(&tag[..TAG]);
        URL_SAFE_NO_PAD.encode(bytes)
    }

    fn authenticate(
        mut mac: HmacSha256,
        bytes: &[u8; TOKEN_BYTES],
        actor: UserId,
        owner: Option<UserId>,
    ) -> Result<(), VerificationError> {
        mac.update(&bytes[..PAYLOAD]);
        mac.verify_truncated_left(&bytes[PAYLOAD..])
            .map_err(|_| VerificationError::Authentication)?;
        if actor.0 <= 0 {
            return Err(VerificationError::Invalid);
        }
        if owner.is_some_and(|owner| owner != actor) {
            return Err(VerificationError::Owner);
        }
        Ok(())
    }

    /// Returns 54 ASCII bytes, below Telegram's 64-byte callback limit.
    pub fn encode(
        &self,
        scope: &Scope,
        claims: CallbackClaims,
    ) -> Result<String, VerificationError> {
        let mut bytes = [0; TOKEN_BYTES];
        bytes[0] = 1;
        bytes[2..4].copy_from_slice(&claims.route.to_be_bytes());
        bytes[4..12].copy_from_slice(&claims.generation.to_be_bytes());
        bytes[12..16].copy_from_slice(&claims.expires_at.to_be_bytes());
        bytes[16..24].copy_from_slice(&claims.argument.to_be_bytes());
        let mac = self.scope_mac(self.active, scope, CALLBACK_DOMAIN)?;
        Ok(Self::encode_token(mac, self.active, bytes))
    }
    pub fn verify(
        &self,
        token: &str,
        scope: &Scope,
        actor: UserId,
        generation: u64,
        now: u64,
    ) -> Result<CallbackClaims, VerificationError> {
        self.verify_bytes(token.as_bytes(), scope, actor, generation, now)
    }

    pub(crate) fn verify_bytes(
        &self,
        token: &[u8],
        scope: &Scope,
        actor: UserId,
        generation: u64,
        now: u64,
    ) -> Result<CallbackClaims, VerificationError> {
        let bytes = decode_token(token, 1)?;
        let mac = self.scope_mac(bytes[1], scope, CALLBACK_DOMAIN)?;
        Self::authenticate(mac, &bytes, actor, scope.owner)?;
        let claims = CallbackClaims {
            route: u16::from_be_bytes(
                bytes[2..4]
                    .try_into()
                    .map_err(|_| VerificationError::Invalid)?,
            ),
            generation: u64::from_be_bytes(
                bytes[4..12]
                    .try_into()
                    .map_err(|_| VerificationError::Invalid)?,
            ),
            expires_at: u32::from_be_bytes(
                bytes[12..16]
                    .try_into()
                    .map_err(|_| VerificationError::Invalid)?,
            ),
            argument: u64::from_be_bytes(
                bytes[16..24]
                    .try_into()
                    .map_err(|_| VerificationError::Invalid)?,
            ),
        };
        if u64::from(claims.expires_at) <= now {
            return Err(VerificationError::Expired);
        }
        if claims.generation != generation {
            return Err(VerificationError::Stale);
        }
        Ok(claims)
    }

    pub(crate) fn sign_offer(&self, scope: &Scope) -> Result<OfferMac, VerificationError> {
        self.offer_mac(scope, self.active)
    }

    pub(crate) fn offer_mac(
        &self,
        scope: &Scope,
        key_id: u8,
    ) -> Result<OfferMac, VerificationError> {
        Ok(OfferMac {
            prefix: self.scope_mac(key_id, scope, OFFER_DOMAIN)?,
            key_id,
            owner: scope.owner,
        })
    }
}

// An offer can have many buttons. Bind the HMAC to the exact scope and
// key once, before appending each token's own payload and finalizing.
pub(crate) struct OfferMac {
    prefix: HmacSha256,
    key_id: u8,
    owner: Option<UserId>,
}

impl OfferMac {
    pub(crate) fn encode(&self, id: uuid::Uuid, button: u16, expires_at: u32) -> String {
        let mut bytes = [0; TOKEN_BYTES];
        bytes[0] = 2;
        bytes[2..4].copy_from_slice(&button.to_be_bytes());
        bytes[4..8].copy_from_slice(&expires_at.to_be_bytes());
        bytes[8..24].copy_from_slice(id.as_bytes());
        CallbackCodec::encode_token(self.prefix.clone(), self.key_id, bytes)
    }

    pub(crate) fn verify(
        &self,
        token: &OfferToken<'_>,
        actor: UserId,
        now: u64,
    ) -> Result<(uuid::Uuid, u16, u32), VerificationError> {
        if token.key_id() != self.key_id {
            return Err(VerificationError::Authentication);
        }
        CallbackCodec::authenticate(self.prefix.clone(), &token.bytes, actor, self.owner)?;
        let expires_at = u32::from_be_bytes(token.bytes[4..8].try_into().expect("offer expiry"));
        if u64::from(expires_at) <= now {
            return Err(VerificationError::Expired);
        }
        let button = u16::from_be_bytes(token.bytes[2..4].try_into().expect("offer button"));
        Ok((token.id_hint(), button, expires_at))
    }
}

pub(crate) struct OfferToken<'a> {
    encoded: &'a [u8],
    bytes: [u8; TOKEN_BYTES],
}

impl<'a> OfferToken<'a> {
    pub(crate) fn decode(encoded: &'a [u8]) -> Result<Self, VerificationError> {
        Ok(Self {
            encoded,
            bytes: decode_token(encoded, 2)?,
        })
    }

    /// Only a lookup hint until the caller authenticates the offer.
    pub(crate) fn id_hint(&self) -> uuid::Uuid {
        uuid::Uuid::from_bytes(self.bytes[8..24].try_into().expect("offer UUID"))
    }

    /// Only a wire key ID until the caller authenticates the offer.
    pub(crate) fn key_id(&self) -> u8 {
        self.bytes[1]
    }

    pub(crate) fn encoded(&self) -> &'a [u8] {
        self.encoded
    }
}

fn decode_token(token: &[u8], version: u8) -> Result<[u8; TOKEN_BYTES], VerificationError> {
    if token.len() != TOKEN_LEN {
        return Err(VerificationError::Invalid);
    }
    let mut bytes = [0; TOKEN_BYTES];
    let written = URL_SAFE_NO_PAD
        .decode_slice(token, &mut bytes)
        .map_err(|_| VerificationError::Invalid)?;
    if written != TOKEN_BYTES || bytes[0] != version {
        return Err(VerificationError::Invalid);
    }
    Ok(bytes)
}

#[derive(Clone, Serialize, Deserialize)]
pub struct MiniAppUser {
    pub id: i64,
    #[serde(default)]
    pub first_name: String,
    pub last_name: Option<String>,
    pub username: Option<String>,
    pub language_code: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone)]
pub struct VerifiedInitData {
    pub auth_date: u64,
    pub user: Option<MiniAppUser>,
    /// Only fields covered by the authentication check: neither route returns
    /// `hash`, and the Ed25519 route omits its own `signature` proof as well.
    pub fields: BTreeMap<String, String>,
}

/// Validates the HMAC from Telegram's official Mini App algorithm, duplicate
/// parameters, timestamp freshness, and user identity. Never trust initDataUnsafe.
/// Allows up to 30 seconds of future clock skew. Fresh data is replayable; use
/// application nonces for one-time actions.
pub fn verify_mini_app(
    data: &str,
    bot_token: &str,
    now: u64,
    max_age: u64,
) -> Result<VerifiedInitData, VerificationError> {
    if bot_token.is_empty() || max_age == 0 {
        return Err(VerificationError::Invalid);
    }
    let (fields, hash) = init_fields(data, InitProof::Hash)?;
    let mut tag = [0u8; 32];
    if hash.len() != tag.len() * 2 {
        return Err(VerificationError::Invalid);
    }
    let (digits, _) = hash.as_bytes().as_chunks::<2>();
    for (byte, &[hi, lo]) in tag.iter_mut().zip(digits) {
        *byte = hex_byte(hi, lo).ok_or(VerificationError::Invalid)?;
    }
    static SECRET_DERIVATION: LazyLock<HmacSha256> =
        LazyLock::new(|| hmac_key(WEB_APP_DATA.as_bytes()));
    let mut secret = SECRET_DERIVATION.clone();
    secret.update(bot_token.as_bytes());
    let mut mac = hmac_key(&secret.finalize().into_bytes());
    init_check(&fields, |part| mac.update(part.as_bytes()));
    mac.verify_slice(&tag)
        .map_err(|_| VerificationError::Authentication)?;
    finish_init(fields, now, max_age)
}

enum InitProof {
    Hash,
    Signature,
}

// Keep unescaped components borrowed until authentication and typed validation
// succeed. Escaped components are decoded once and move into the result.
type InitFields<'a> = BTreeMap<Cow<'a, str>, Cow<'a, str>>;

fn init_fields(
    data: &str,
    proof: InitProof,
) -> Result<(InitFields<'_>, Cow<'_, str>), VerificationError> {
    if data.len() > 16384 {
        return Err(VerificationError::Invalid);
    }
    let mut fields = BTreeMap::new();
    let (mut hash, mut signature) = (None, None);
    for pair in data.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').ok_or(VerificationError::Invalid)?;
        let key = decode_init_component(key)?;
        let value = decode_init_component(value)?;
        // Decoded delimiters must not make different field sets share a check string.
        if key.is_empty()
            || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || value.contains(['\n', '\r'])
        {
            return Err(VerificationError::Invalid);
        }
        let duplicate = match key.as_ref() {
            "hash" => hash.replace(value).is_some(),
            "signature" if matches!(proof, InitProof::Signature) => {
                signature.replace(value).is_some()
            }
            _ => fields.insert(key, value).is_some(),
        };
        if duplicate {
            return Err(VerificationError::Invalid);
        }
    }
    let proof = match proof {
        InitProof::Hash => hash,
        InitProof::Signature => signature,
    }
    .ok_or(VerificationError::Invalid)?;
    Ok((fields, proof))
}

fn decode_init_component(component: &str) -> Result<Cow<'_, str>, VerificationError> {
    let bytes = component.as_bytes();
    let Some(first) = bytes.iter().position(|b| matches!(b, b'%' | b'+')) else {
        return Ok(Cow::Borrowed(component));
    };
    let mut decoded = Vec::with_capacity(bytes.len());
    decoded.extend_from_slice(&bytes[..first]);
    let mut rest = &bytes[first..];
    while let Some((&byte, tail)) = rest.split_first() {
        rest = tail;
        decoded.push(match byte {
            b'+' => b' ',
            b'%' => {
                let [hi, lo, tail @ ..] = tail else {
                    return Err(VerificationError::Invalid);
                };
                rest = tail;
                hex_byte(*hi, *lo).ok_or(VerificationError::Invalid)?
            }
            _ => byte,
        });
    }
    // Lossy decoding could turn malformed input into a different, signed value.
    String::from_utf8(decoded)
        .map(Cow::Owned)
        .map_err(|_| VerificationError::Invalid)
}

fn hex_byte(hi: u8, lo: u8) -> Option<u8> {
    fn nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
    Some(nibble(hi)? << 4 | nibble(lo)?)
}

fn init_check(fields: &InitFields<'_>, mut write: impl FnMut(&str)) {
    for (i, (key, value)) in fields.iter().enumerate() {
        if i != 0 {
            write("\n");
        }
        write(key);
        write("=");
        write(value);
    }
}

fn finish_init(
    fields: InitFields<'_>,
    now: u64,
    max_age: u64,
) -> Result<VerifiedInitData, VerificationError> {
    let auth_date: u64 = fields
        .get("auth_date")
        .ok_or(VerificationError::Invalid)?
        .parse()
        .map_err(|_| VerificationError::Invalid)?;
    if auth_date > now.saturating_add(30) || now.saturating_sub(auth_date) > max_age {
        return Err(VerificationError::Expired);
    }
    let user: Option<MiniAppUser> = fields
        .get("user")
        .map(|s| serde_json::from_str(s).map_err(|_| VerificationError::Invalid))
        .transpose()?;
    if user.as_ref().is_some_and(|user| user.id <= 0) {
        return Err(VerificationError::Invalid);
    }
    Ok(VerifiedInitData {
        auth_date,
        user,
        fields: fields
            .into_iter()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect(),
    })
}

impl std::fmt::Debug for MiniAppUser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MiniAppUser").finish_non_exhaustive()
    }
}
impl std::fmt::Debug for VerifiedInitData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedInitData")
            .field("auth_date", &self.auth_date)
            .finish_non_exhaustive()
    }
}

/// Telegram publishes separate verification keys for its production and test DCs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MiniAppEnvironment {
    Production,
    Test,
}
impl MiniAppEnvironment {
    fn key(self) -> Result<&'static VerifyingKey, VerificationError> {
        static PRODUCTION: LazyLock<Result<VerifyingKey, SignatureError>> = LazyLock::new(|| {
            VerifyingKey::from_bytes(&[
                0xe7, 0xbf, 0x03, 0xa2, 0xfa, 0x46, 0x02, 0xaf, 0x45, 0x80, 0x70, 0x3d, 0x88, 0xdd,
                0xa5, 0xbb, 0x59, 0xf3, 0x2e, 0xd8, 0xb0, 0x2a, 0x56, 0xc1, 0x87, 0xfe, 0x7d, 0x34,
                0xca, 0xed, 0x24, 0x2d,
            ])
        });
        static TEST: LazyLock<Result<VerifyingKey, SignatureError>> = LazyLock::new(|| {
            VerifyingKey::from_bytes(&[
                0x40, 0x05, 0x50, 0x58, 0xa4, 0xee, 0x38, 0x15, 0x6a, 0x06, 0x56, 0x2e, 0x52, 0xee,
                0xce, 0x92, 0xa7, 0x71, 0xbc, 0xd8, 0x34, 0x6a, 0x8c, 0x46, 0x15, 0xcb, 0x73, 0x76,
                0xed, 0xdf, 0x72, 0xec,
            ])
        });
        match self {
            Self::Production => &*PRODUCTION,
            Self::Test => &*TEST,
        }
        .as_ref()
        .map_err(|_| VerificationError::Key)
    }
}

/// Validate Telegram's Ed25519 third-party signature without sharing a bot token.
/// Select the correct Telegram environment explicitly. This verifies freshness
/// (allowing up to 30 seconds of future clock skew) and identity, not application
/// authorization or one-time use.
pub fn verify_mini_app_signature(
    data: &str,
    bot: BotId,
    environment: MiniAppEnvironment,
    now: u64,
    max_age: u64,
) -> Result<VerifiedInitData, VerificationError> {
    use ed25519_dalek::{SIGNATURE_LENGTH, Signature};

    if bot.0 <= 0 || max_age == 0 {
        return Err(VerificationError::Invalid);
    }
    let (fields, encoded) = init_fields(data, InitProof::Signature)?;
    // A 64-byte signature can be unpadded or have exactly two padding bytes.
    let encoded = encoded.strip_suffix("==").unwrap_or(&encoded);
    let mut bytes = [0; SIGNATURE_LENGTH];
    if encoded.len() != (SIGNATURE_LENGTH * 8).div_ceil(6)
        || URL_SAFE_NO_PAD
            .decode_slice(encoded, &mut bytes)
            .map_err(|_| VerificationError::Invalid)?
            != bytes.len()
    {
        return Err(VerificationError::Invalid);
    }
    let signature = Signature::from_bytes(&bytes);
    // The excluded signature is longer than the prefix; decoding never grows
    // the fields, so the wire length is an upper bound on the check string.
    let mut check = String::with_capacity(data.len());
    writeln!(check, "{}:{WEB_APP_DATA}", bot.0).expect("writing to a String cannot fail");
    init_check(&fields, |part| check.push_str(part));
    environment
        .key()?
        .verify_strict(check.as_bytes(), &signature)
        .map_err(|_| VerificationError::Authentication)?;
    finish_init(fields, now, max_age)
}
