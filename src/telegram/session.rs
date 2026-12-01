//! Crash-safe Grammers session with individually stored peers and cached DC keys.
//! Files are private on Unix. Authentication material is not encrypted at rest.

use super::validation::{peer_id, peer_info_id};
use crate::{model::Peer, store::StoreError};
use ::redb::{
    Database, ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata, Table,
    TableDefinition, WriteTransaction, backends::FileBackend,
};
use grammers_session::{BoxFuture, Session, SessionData, types::*};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::{
    collections::HashMap,
    net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6},
    path::Path,
    sync::{Arc, RwLock},
};
use tokio::sync::Mutex;
use tokio_util::task::AbortOnDropHandle;

const HOME_DC: TableDefinition<(), i32> = TableDefinition::new("uigram_telegram_home_dc");
const DC_OPTIONS: TableDefinition<i32, &[u8]> = TableDefinition::new("uigram_telegram_dc_options");
const PEERS: TableDefinition<&[u8; 9], &[u8]> = TableDefinition::new("uigram_telegram_peers");
const UPDATE_SCALARS: TableDefinition<u8, i32> =
    TableDefinition::new("uigram_telegram_update_scalars");
const CHANNELS: TableDefinition<i64, i32> = TableDefinition::new("uigram_telegram_channels");

const PTS: u8 = 0;
const QTS: u8 = 1;
const DATE: u8 = 2;
const SEQ: u8 = 3;

struct Header {
    home_dc: i32,
    dc_options: HashMap<i32, DcOption>,
}

#[derive(Clone)]
pub struct PersistentSession {
    db: Arc<Database>,
    header: Arc<RwLock<Header>>,
    writer: Arc<Mutex<()>>,
}

fn db_error(error: impl Into<::redb::Error>) -> StoreError {
    use ::redb::Error;
    let error = error.into();
    match &error {
        Error::Corrupted(_)
        | Error::TableDoesNotExist(_)
        | Error::TableTypeMismatch(_)
        | Error::TableIsMultimap(_)
        | Error::TypeDefinitionChanged(_) => StoreError::Corrupt(error.to_string()),
        Error::Io(io)
            if matches!(
                io.kind(),
                std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof
            ) =>
        {
            StoreError::Corrupt(error.to_string())
        }
        Error::UpgradeRequired(_) => StoreError::Invalid(error.to_string()),
        _ => unavailable(error),
    }
}

fn unavailable(error: impl std::fmt::Display) -> StoreError {
    StoreError::Unavailable(error.to_string())
}

fn corrupt(reason: &'static str) -> StoreError {
    StoreError::Corrupt(reason.into())
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, tail) = bytes.split_first_chunk()?;
    *bytes = tail;
    Some(*head)
}

// IPv4 address/port, IPv6 address/port/flow/scope, and an optional full key.
// Absence of the key is represented by the end of the row. The ID is the table key.
const DC_ADDRESS_BYTES: usize = 32;
const DC_MAX_BYTES: usize = DC_ADDRESS_BYTES + 256;

fn encode_dc<'a>(option: &DcOption, bytes: &'a mut [u8; DC_MAX_BYTES]) -> &'a [u8] {
    let DcOption {
        id: _,
        ipv4,
        ipv6,
        auth_key,
    } = option;
    bytes[..4].copy_from_slice(&ipv4.ip().octets());
    bytes[4..6].copy_from_slice(&ipv4.port().to_le_bytes());
    bytes[6..22].copy_from_slice(&ipv6.ip().octets());
    bytes[22..24].copy_from_slice(&ipv6.port().to_le_bytes());
    bytes[24..28].copy_from_slice(&ipv6.flowinfo().to_le_bytes());
    bytes[28..DC_ADDRESS_BYTES].copy_from_slice(&ipv6.scope_id().to_le_bytes());
    if let Some(key) = auth_key {
        bytes[DC_ADDRESS_BYTES..].copy_from_slice(key);
        bytes
    } else {
        &bytes[..DC_ADDRESS_BYTES]
    }
}

fn decode_dc(id: i32, mut bytes: &[u8]) -> Option<DcOption> {
    let ipv4 = SocketAddrV4::new(
        Ipv4Addr::from(take::<4>(&mut bytes)?),
        u16::from_le_bytes(take(&mut bytes)?),
    );
    let ipv6 = SocketAddrV6::new(
        Ipv6Addr::from(take::<16>(&mut bytes)?),
        u16::from_le_bytes(take(&mut bytes)?),
        u32::from_le_bytes(take(&mut bytes)?),
        u32::from_le_bytes(take(&mut bytes)?),
    );
    let auth_key = if bytes.is_empty() {
        None
    } else {
        Some(bytes.try_into().ok()?)
    };
    Some(DcOption {
        id,
        ipv4,
        ipv6,
        auth_key,
    })
}

fn read_header(txn: &ReadTransaction) -> Result<Header, StoreError> {
    let home_dc = txn
        .open_table(HOME_DC)
        .map_err(db_error)?
        .get(())
        .map_err(db_error)?
        .ok_or_else(|| corrupt("session home DC missing"))?
        .value();
    let table = txn.open_table(DC_OPTIONS).map_err(db_error)?;
    let mut dc_options = HashMap::new();
    for row in table.iter().map_err(db_error)? {
        let (id, value) = row.map_err(db_error)?;
        let id = id.value();
        let option =
            decode_dc(id, value.value()).ok_or_else(|| corrupt("invalid session DC option"))?;
        dc_options.insert(id, option);
    }
    Ok(Header {
        home_dc,
        dc_options,
    })
}

// A distinct key for the self alias; Grammers' internal sentinel is not persisted.
const SELF_PEER_KEY: [u8; 9] = [0; 9];

fn peer_key(peer: PeerId) -> [u8; 9] {
    let mut key = SELF_PEER_KEY;
    if let Some(id) = peer.bot_api_dialog_id() {
        key[0] = 1;
        key[1..].copy_from_slice(&id.to_le_bytes());
    }
    key
}

fn is_self(peer: &PeerInfo) -> bool {
    matches!(
        peer,
        PeerInfo::User {
            is_self: Some(true),
            ..
        }
    )
}

fn clear_self(peer: &mut PeerInfo) {
    let PeerInfo::User { is_self, .. } = peer else {
        unreachable!("only user rows can carry the self flag");
    };
    *is_self = Some(false);
}

const PEER_MAX_BYTES: usize = 1 + 8 + 2 + 8;

fn encode_flag(value: Option<bool>) -> u8 {
    match value {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    }
}

fn decode_flag(value: u8) -> Option<Option<bool>> {
    match value {
        0 => Some(None),
        1 => Some(Some(false)),
        2 => Some(Some(true)),
        _ => None,
    }
}

// Tag and bare ID, followed by variant-specific metadata and an optional access hash.
fn encode_peer<'a>(peer: &PeerInfo, bytes: &'a mut [u8; PEER_MAX_BYTES]) -> &'a [u8] {
    let (id, mut end, auth) = match *peer {
        PeerInfo::User {
            id,
            auth,
            bot,
            is_self,
        } => {
            bytes[0] = b'u';
            bytes[9] = encode_flag(bot);
            bytes[10] = encode_flag(is_self);
            (id, 11, auth)
        }
        PeerInfo::Chat { id } => {
            bytes[0] = b'g';
            (id, 9, None)
        }
        PeerInfo::Channel { id, auth, kind } => {
            bytes[0] = b'c';
            bytes[9] = match kind {
                None => 0,
                Some(ChannelKind::Broadcast) => 1,
                Some(ChannelKind::Megagroup) => 2,
                Some(ChannelKind::Gigagroup) => 3,
                Some(ChannelKind::Community) => 4,
            };
            (id, 10, auth)
        }
    };
    bytes[1..9].copy_from_slice(&id.to_le_bytes());
    if let Some(auth) = auth {
        bytes[end..end + 8].copy_from_slice(&auth.hash().to_le_bytes());
        end += 8;
    }
    &bytes[..end]
}

fn decode_auth(bytes: &[u8]) -> Option<Option<PeerAuth>> {
    if bytes.is_empty() {
        Some(None)
    } else {
        let hash = i64::from_le_bytes(bytes.try_into().ok()?);
        Some(Some(PeerAuth::from_hash(hash)))
    }
}

fn decode_peer(mut bytes: &[u8]) -> Option<PeerInfo> {
    let [tag] = take(&mut bytes)?;
    let id = i64::from_le_bytes(take(&mut bytes)?);
    match (tag, bytes) {
        (b'u', [bot, is_self, auth @ ..]) => Some(PeerInfo::User {
            id,
            auth: decode_auth(auth)?,
            bot: decode_flag(*bot)?,
            is_self: decode_flag(*is_self)?,
        }),
        (b'g', []) => Some(PeerInfo::Chat { id }),
        (b'c', [kind, auth @ ..]) => Some(PeerInfo::Channel {
            id,
            auth: decode_auth(auth)?,
            kind: match kind {
                0 => None,
                1 => Some(ChannelKind::Broadcast),
                2 => Some(ChannelKind::Megagroup),
                3 => Some(ChannelKind::Gigagroup),
                4 => Some(ChannelKind::Community),
                _ => return None,
            },
        }),
        _ => None,
    }
}

fn alias_mismatch() -> StoreError {
    StoreError::Corrupt("session self peer alias does not match its primary row".into())
}

fn read_peer(
    table: &impl ReadableTable<&'static [u8; 9], &'static [u8]>,
    expected: PeerId,
) -> Result<Option<PeerInfo>, StoreError> {
    table
        .get(&peer_key(expected))
        .map_err(db_error)?
        .map(|row| {
            let peer = decode_peer(row.value()).ok_or_else(|| corrupt("invalid session peer"))?;
            let id = peer_info_id(&peer);
            let matches = if expected == PeerId::self_user() {
                id.is_some() && is_self(&peer)
            } else {
                id == Some(expected)
            };
            if !matches {
                return Err(StoreError::Corrupt(
                    "session peer identity does not match its key".into(),
                ));
            }
            Ok(peer)
        })
        .transpose()
}

fn validate_counters(values: &[i32]) -> Result<(), &'static str> {
    if values.iter().any(|&value| value < 0) {
        return Err("negative session update cursor");
    }
    Ok(())
}

fn validate_channel(id: i64, pts: i32) -> Result<(), &'static str> {
    if peer_id(Peer::Channel(id)).is_none() {
        return Err("invalid session channel identity");
    }
    validate_counters(&[pts])
}

fn canonicalize_state(state: &mut UpdatesState) -> Result<(), &'static str> {
    validate_counters(&[state.pts, state.qts, state.date, state.seq])?;
    let mut previous = 0;
    let mut unordered = false;
    for channel in &state.channels {
        validate_channel(channel.id, channel.pts)?;
        if channel.id == previous {
            return Err("duplicate session channel identity");
        }
        unordered |= channel.id < previous;
        previous = channel.id;
    }
    // Native checkpoints already arrive in order.
    if unordered {
        state.channels.sort_unstable_by_key(|channel| channel.id);
        if state
            .channels
            .windows(2)
            .any(|pair| pair[0].id == pair[1].id)
        {
            return Err("duplicate session channel identity");
        }
    }
    Ok(())
}

fn read_counter(table: &impl ReadableTable<u8, i32>, key: u8) -> Result<i32, StoreError> {
    let value = table
        .get(key)
        .map_err(db_error)?
        .ok_or_else(|| corrupt("session update scalar missing"))?
        .value();
    validate_counters(&[value]).map_err(corrupt)?;
    Ok(value)
}

fn read_scalars(txn: &ReadTransaction) -> Result<UpdatesState, StoreError> {
    let table = txn.open_table(UPDATE_SCALARS).map_err(db_error)?;
    if table.len().map_err(db_error)? != 4 {
        return Err(corrupt("invalid session update scalars"));
    }
    Ok(UpdatesState {
        pts: read_counter(&table, PTS)?,
        qts: read_counter(&table, QTS)?,
        date: read_counter(&table, DATE)?,
        seq: read_counter(&table, SEQ)?,
        channels: Vec::new(),
    })
}

fn scalar_rows(state: &UpdatesState) -> [(u8, i32); 4] {
    [
        (PTS, state.pts),
        (QTS, state.qts),
        (DATE, state.date),
        (SEQ, state.seq),
    ]
}

fn channel_rows(
    table: &impl ReadableTable<i64, i32>,
) -> Result<impl Iterator<Item = Result<ChannelState, StoreError>>, StoreError> {
    Ok(table.iter().map_err(db_error)?.map(|row| {
        let (id, pts) = row.map_err(db_error)?;
        let (id, pts) = (id.value(), pts.value());
        validate_channel(id, pts).map_err(corrupt)?;
        Ok(ChannelState { id, pts })
    }))
}

fn read_state(txn: &ReadTransaction) -> Result<UpdatesState, StoreError> {
    let mut state = read_scalars(txn)?;
    let channels = txn.open_table(CHANNELS).map_err(db_error)?;
    state.channels = channel_rows(&channels)?.collect::<Result<_, _>>()?;
    Ok(state)
}

fn set_scalars(txn: &WriteTransaction, counters: &[(u8, i32)]) -> Result<bool, StoreError> {
    let mut table = txn.open_table(UPDATE_SCALARS).map_err(db_error)?;
    let mut changed = false;
    for &(key, value) in counters {
        if read_counter(&table, key)? != value {
            table.insert(key, value).map_err(db_error)?;
            changed = true;
        }
    }
    Ok(changed)
}

fn replace_channels(
    table: &mut Table<'_, i64, i32>,
    current: &impl ReadableTable<i64, i32>,
    mut pending: &[ChannelState],
) -> Result<bool, StoreError> {
    let mut changed = false;
    for row in channel_rows(current)? {
        let ChannelState { id, pts } = row?;
        while let Some((next, tail)) = pending.split_first()
            && next.id < id
        {
            table.insert(next.id, next.pts).map_err(db_error)?;
            changed = true;
            pending = tail;
        }
        if let Some((next, tail)) = pending.split_first()
            && next.id == id
        {
            if next.pts != pts {
                table.insert(id, next.pts).map_err(db_error)?;
                changed = true;
            }
            pending = tail;
        } else {
            table.remove(id).map_err(db_error)?;
            changed = true;
        }
    }
    for next in pending {
        table.insert(next.id, next.pts).map_err(db_error)?;
        changed = true;
    }
    Ok(changed)
}

fn invalid_update(reason: &'static str) -> StoreError {
    StoreError::Invalid(reason.into())
}

impl PersistentSession {
    /// Open at startup. One process may own a given session file at a time.
    ///
    /// Use a trusted parent directory: existing sessions are reopened by path
    /// after checking the target's metadata.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let metadata = match path.metadata() {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(db_error(error)),
        };
        let existed = metadata.is_some();
        if let Some(metadata) = metadata {
            if !metadata.is_file() {
                return Err(StoreError::Unavailable(
                    "existing session path does not refer to a regular file".into(),
                ));
            }
            #[cfg(unix)]
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(StoreError::Unavailable(
                    "existing session file is not private".into(),
                ));
            }
        }
        let db = if existed {
            Database::open(path)
        } else {
            let mut options = std::fs::OpenOptions::new();
            options.read(true).write(true).create_new(true);
            #[cfg(unix)]
            options.mode(0o600);
            let file = options.open(path).map_err(db_error)?;
            #[cfg(unix)]
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(db_error)?;
            Database::builder().create_with_backend(FileBackend::new(file))
        }
        .map_err(db_error)?;
        Self::load(db, existed)
    }

    fn load(db: Database, existed: bool) -> Result<Self, StoreError> {
        let header = if existed {
            let txn = db.begin_read().map_err(db_error)?;
            let header = read_header(&txn)?;
            txn.open_table(PEERS).map_err(db_error)?;
            read_scalars(&txn)?;
            let channels = txn.open_table(CHANNELS).map_err(db_error)?;
            for channel in channel_rows(&channels)? {
                channel?;
            }
            header
        } else {
            let defaults = SessionData::default();
            let header = Header {
                home_dc: defaults.home_dc,
                dc_options: defaults.dc_options,
            };
            let txn = db.begin_write().map_err(db_error)?;
            {
                txn.open_table(HOME_DC)
                    .map_err(db_error)?
                    .insert((), header.home_dc)
                    .map_err(db_error)?;
                let mut options = txn.open_table(DC_OPTIONS).map_err(db_error)?;
                let mut bytes = [0; DC_MAX_BYTES];
                for (&id, option) in &header.dc_options {
                    options
                        .insert(id, encode_dc(option, &mut bytes))
                        .map_err(db_error)?;
                }
                let mut scalars = txn.open_table(UPDATE_SCALARS).map_err(db_error)?;
                for (key, value) in scalar_rows(&defaults.updates_state) {
                    scalars.insert(key, value).map_err(db_error)?;
                }
                let mut channels = txn.open_table(CHANNELS).map_err(db_error)?;
                for ChannelState { id, pts } in defaults.updates_state.channels {
                    channels.insert(id, pts).map_err(db_error)?;
                }
                txn.open_table(PEERS).map_err(db_error)?;
            }
            txn.commit().map_err(db_error)?;
            header
        };
        Ok(Self {
            db: Arc::new(db),
            header: Arc::new(RwLock::new(header)),
            writer: Arc::new(Mutex::new(())),
        })
    }

    async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&ReadTransaction) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let db = self.db.clone();
        AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            let txn = db.begin_read().map_err(db_error)?;
            read(&txn)
        }))
        .await
        .map_err(unavailable)?
    }

    async fn write(
        &self,
        write: impl FnOnce(&Database) -> Result<(), StoreError> + Send + 'static,
    ) -> Result<(), StoreError> {
        let guard = self.writer.clone().lock_owned().await;
        let db = self.db.clone();
        AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            // If this has started, keep the writer lock until it settles so a
            // cancelled caller cannot reorder a retry or later checkpoint.
            let _guard = guard;
            write(&db)
        }))
        .await
        .map_err(unavailable)?
    }

    async fn cache_peer_rows(
        &self,
        peers: impl IntoIterator<Item = PeerInfo> + Send + 'static,
    ) -> Result<(), StoreError> {
        self.write(move |db| {
            let txn = db.begin_write().map_err(db_error)?;
            let mut changed = false;
            {
                let mut table = txn.open_table(PEERS).map_err(db_error)?;
                let alias_id = PeerId::self_user();
                let mut bytes = [0; PEER_MAX_BYTES];
                for mut peer in peers {
                    let id = peer_info_id(&peer).ok_or_else(|| {
                        StoreError::Invalid("invalid session peer identity".into())
                    })?;
                    let existing = read_peer(&table, id)?;
                    let was_self = existing.as_ref().is_some_and(is_self);
                    let claims_self = is_self(&peer);
                    let (mut merged, mut peer_changed) = if let Some(existing) = &existing {
                        // Telegram's zero hash is ambient authority, not a replacement
                        // for a cached full access hash. Merge the other fields normally.
                        if let PeerInfo::User { auth, .. } | PeerInfo::Channel { auth, .. } =
                            &mut peer
                            && *auth == Some(PeerAuth::default())
                            && existing.auth().is_some_and(|auth| auth.hash() != 0)
                        {
                            *auth = None;
                        }
                        let mut merged = existing.clone();
                        if !merged.extend_info(&peer) {
                            return Err(StoreError::Corrupt(
                                "session peer identity does not match its key".into(),
                            ));
                        }
                        let changed = merged != *existing;
                        (merged, changed)
                    } else {
                        (peer, true)
                    };
                    let now_self = is_self(&merged);
                    let write_alias = if now_self || was_self {
                        match read_peer(&table, alias_id)? {
                            Some(previous) if previous.id() == id => {
                                // Check the stored pair, not the merged observation, before
                                // overwriting or removing the alias.
                                if existing.as_ref() != Some(&previous) {
                                    return Err(alias_mismatch());
                                }
                                if now_self {
                                    peer_changed
                                } else {
                                    table.remove(&SELF_PEER_KEY).map_err(db_error)?;
                                    changed = true;
                                    false
                                }
                            }
                            Some(mut previous) if now_self => {
                                let previous_id = previous.id();
                                let primary = read_peer(&table, previous_id)?;
                                if primary.as_ref() != Some(&previous) {
                                    return Err(alias_mismatch());
                                }
                                if claims_self {
                                    // Replacing the alias also demotes its old primary.
                                    // A later partial observation must not revive it.
                                    clear_self(&mut previous);
                                    table
                                        .insert(
                                            &peer_key(previous_id),
                                            encode_peer(&previous, &mut bytes),
                                        )
                                        .map_err(db_error)?;
                                    true
                                } else {
                                    // An inherited self flag is not a claim on an
                                    // alias now known to belong to someone else.
                                    clear_self(&mut merged);
                                    peer_changed = true;
                                    false
                                }
                            }
                            _ => now_self,
                        }
                    } else {
                        false
                    };
                    if peer_changed || write_alias {
                        let value = encode_peer(&merged, &mut bytes);
                        if peer_changed {
                            table.insert(&peer_key(id), value).map_err(db_error)?;
                        }
                        if write_alias {
                            table.insert(&SELF_PEER_KEY, value).map_err(db_error)?;
                        }
                        changed = true;
                    }
                }
            }
            if changed {
                txn.commit().map_err(db_error)
            } else {
                txn.abort().map_err(db_error)
            }
        })
        .await
    }
}

impl Session for PersistentSession {
    type Error = StoreError;
    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        Ok(self.header.read().map_err(unavailable)?.home_dc)
    }
    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        Ok(self
            .header
            .read()
            .map_err(unavailable)?
            .dc_options
            .get(&dc_id)
            .cloned())
    }
    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        let cache = self.header.clone();
        Box::pin(self.write(move |db| {
            if cache.read().map_err(unavailable)?.home_dc == dc_id {
                return Ok(());
            }
            let txn = db.begin_write().map_err(db_error)?;
            txn.open_table(HOME_DC)
                .map_err(db_error)?
                .insert((), dc_id)
                .map_err(db_error)?;
            txn.commit().map_err(db_error)?;
            cache.write().map_err(unavailable)?.home_dc = dc_id;
            Ok(())
        }))
    }
    fn set_dc_option(&self, option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let option = option.clone();
        let cache = self.header.clone();
        Box::pin(self.write(move |db| {
            if cache
                .read()
                .map_err(unavailable)?
                .dc_options
                .get(&option.id)
                == Some(&option)
            {
                return Ok(());
            }
            let txn = db.begin_write().map_err(db_error)?;
            let mut bytes = [0; DC_MAX_BYTES];
            txn.open_table(DC_OPTIONS)
                .map_err(db_error)?
                .insert(option.id, encode_dc(&option, &mut bytes))
                .map_err(db_error)?;
            txn.commit().map_err(db_error)?;
            cache
                .write()
                .map_err(unavailable)?
                .dc_options
                .insert(option.id, option);
            Ok(())
        }))
    }
    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(self.read(move |txn| {
            let table = txn.open_table(PEERS).map_err(db_error)?;
            let stored = read_peer(&table, peer)?;
            if peer == PeerId::self_user()
                && let Some(info) = &stored
            {
                // The alias and its primary must describe the same user in one snapshot.
                let primary = read_peer(&table, info.id())?;
                if primary.as_ref() != Some(info) {
                    return Err(alias_mismatch());
                }
            }
            Ok(stored)
        }))
    }
    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(self.cache_peer_rows(std::iter::once(peer)))
    }
    fn cache_peers(&self, peers: Vec<PeerInfo>) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            if peers.is_empty() {
                return Ok(());
            }
            self.cache_peer_rows(peers).await
        })
    }
    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        Box::pin(self.read(read_state))
    }
    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(self.write(move |db| {
            let txn = db.begin_write().map_err(db_error)?;
            let changed = match update {
                UpdateState::All(mut state) => {
                    canonicalize_state(&mut state).map_err(invalid_update)?;
                    // The serialized writer makes this snapshot the write's base.
                    // Its ordered scan lets us edit only differing channels.
                    let read = db.begin_read().map_err(db_error)?;
                    let current = read.open_table(CHANNELS).map_err(db_error)?;
                    let scalars_changed = set_scalars(&txn, &scalar_rows(&state))?;
                    let mut channels = txn.open_table(CHANNELS).map_err(db_error)?;
                    let channels_changed =
                        replace_channels(&mut channels, &current, &state.channels)?;
                    scalars_changed || channels_changed
                }
                UpdateState::Primary { pts, date, seq } => {
                    validate_counters(&[pts, date, seq]).map_err(invalid_update)?;
                    set_scalars(&txn, &[(PTS, pts), (DATE, date), (SEQ, seq)])?
                }
                UpdateState::Secondary { qts } => {
                    validate_counters(&[qts]).map_err(invalid_update)?;
                    set_scalars(&txn, &[(QTS, qts)])?
                }
                UpdateState::Channel { id, pts } => {
                    validate_channel(id, pts).map_err(invalid_update)?;
                    let mut table = txn.open_table(CHANNELS).map_err(db_error)?;
                    let current = table.get(id).map_err(db_error)?.map(|row| row.value());
                    if let Some(current) = current {
                        validate_counters(&[current]).map_err(corrupt)?;
                    }
                    if current == Some(pts) {
                        false
                    } else {
                        table.insert(id, pts).map_err(db_error)?;
                        true
                    }
                }
            };
            if changed {
                txn.commit().map_err(db_error)
            } else {
                txn.abort().map_err(db_error)
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::redb::backends::InMemoryBackend;

    fn session() -> PersistentSession {
        let db = Database::builder()
            .create_with_backend(InMemoryBackend::new())
            .unwrap();
        PersistentSession::load(db, false).unwrap()
    }

    #[tokio::test]
    async fn replaces_channels_atomically_and_reads_them_in_key_order() {
        let session = session();
        let state = UpdatesState {
            pts: 1,
            qts: 2,
            date: 3,
            seq: 4,
            channels: vec![
                ChannelState { id: 4, pts: 5 },
                ChannelState { id: 2, pts: 6 },
            ],
        };
        session
            .set_update_state(UpdateState::All(state))
            .await
            .unwrap();
        session
            .set_update_state(UpdateState::Primary {
                pts: 7,
                date: 8,
                seq: 9,
            })
            .await
            .unwrap();
        session
            .set_update_state(UpdateState::Channel { id: 2, pts: 10 })
            .await
            .unwrap();
        session
            .set_update_state(UpdateState::Secondary { qts: 11 })
            .await
            .unwrap();
        assert_eq!(
            session.updates_state().await.unwrap(),
            UpdatesState {
                pts: 7,
                qts: 11,
                date: 8,
                seq: 9,
                channels: vec![
                    ChannelState { id: 2, pts: 10 },
                    ChannelState { id: 4, pts: 5 }
                ],
            }
        );

        let next = UpdatesState {
            pts: 12,
            channels: vec![
                ChannelState { id: 5, pts: 15 },
                ChannelState { id: 2, pts: 14 },
                ChannelState { id: 1, pts: 13 },
            ],
            ..UpdatesState::default()
        };
        session
            .set_update_state(UpdateState::All(next.clone()))
            .await
            .unwrap();
        let mut expected = next;
        expected.channels.sort_unstable_by_key(|channel| channel.id);
        assert_eq!(session.updates_state().await.unwrap(), expected);

        let mut duplicate = expected.clone();
        duplicate.pts += 1;
        duplicate.channels.push(ChannelState { id: 1, pts: 16 });
        assert!(matches!(
            session.set_update_state(UpdateState::All(duplicate)).await,
            Err(StoreError::Invalid(_))
        ));
        assert_eq!(session.updates_state().await.unwrap(), expected);
    }

    #[tokio::test]
    async fn narrow_checkpoints_do_not_read_unrelated_channels() {
        let session = session();
        let txn = session.db.begin_write().unwrap();
        txn.open_table(CHANNELS).unwrap().insert(3, -1).unwrap();
        txn.commit().unwrap();

        session
            .set_update_state(UpdateState::Channel { id: 1, pts: 5 })
            .await
            .unwrap();
        session
            .set_update_state(UpdateState::Primary {
                pts: 6,
                date: 7,
                seq: 8,
            })
            .await
            .unwrap();
        assert!(matches!(
            session
                .set_update_state(UpdateState::Channel { id: 3, pts: 0 })
                .await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            session.updates_state().await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            session
                .set_update_state(UpdateState::All(UpdatesState::default()))
                .await,
            Err(StoreError::Corrupt(_))
        ));

        let txn = session.db.begin_write().unwrap();
        txn.open_table(CHANNELS).unwrap().remove(3).unwrap();
        txn.commit().unwrap();
        assert_eq!(
            session.updates_state().await.unwrap(),
            UpdatesState {
                pts: 6,
                date: 7,
                seq: 8,
                channels: vec![ChannelState { id: 1, pts: 5 }],
                ..UpdatesState::default()
            }
        );
    }

    #[tokio::test]
    async fn restores_full_dc_options_and_rejects_incomplete_rows() {
        let session = session();
        let option = DcOption {
            id: 10,
            ipv4: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 443),
            ipv6: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 8443, 0x12345, 13),
            auth_key: Some([0xa5; 256]),
        };
        session.set_home_dc_id(option.id).await.unwrap();
        session.set_dc_option(&option).await.unwrap();
        let db = Arc::try_unwrap(session.db).ok().unwrap();
        let restored = PersistentSession::load(db, true).unwrap();
        assert_eq!(restored.home_dc_id().unwrap(), option.id);
        assert_eq!(restored.dc_option(option.id).unwrap(), Some(option.clone()));

        let db = Arc::try_unwrap(restored.db).ok().unwrap();
        let txn = db.begin_write().unwrap();
        let mut bytes = [0; DC_MAX_BYTES];
        let value = encode_dc(&option, &mut bytes);
        txn.open_table(DC_OPTIONS)
            .unwrap()
            .insert(option.id, &value[..value.len() - 1])
            .unwrap();
        txn.commit().unwrap();
        assert!(matches!(
            PersistentSession::load(db, true),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[tokio::test]
    async fn peer_alias_replacement_preserves_authority_and_rolls_back_failed_batches() {
        let session = session();
        let old = PeerInfo::User {
            id: 20,
            auth: Some(PeerAuth::from_hash(i64::MIN)),
            bot: None,
            is_self: Some(true),
        };
        let new = PeerInfo::User {
            id: 21,
            auth: None,
            bot: Some(false),
            is_self: Some(true),
        };
        let alias = PeerId::self_user();
        session.cache_peer(old.clone()).await.unwrap();
        let invalid = PeerInfo::Chat { id: 0 };
        assert!(matches!(
            session.cache_peers(vec![new.clone(), invalid]).await,
            Err(StoreError::Invalid(_))
        ));
        assert_eq!(session.peer(alias).await.unwrap(), Some(old.clone()));
        assert_eq!(session.peer(new.id()).await.unwrap(), None);
        session.cache_peer(new.clone()).await.unwrap();
        session
            .cache_peer(PeerInfo::User {
                id: 20,
                auth: Some(PeerAuth::default()),
                bot: Some(true),
                is_self: None,
            })
            .await
            .unwrap();
        assert_eq!(session.peer(alias).await.unwrap(), Some(new));
        assert_eq!(
            session.peer(old.id()).await.unwrap(),
            Some(PeerInfo::User {
                id: 20,
                auth: Some(PeerAuth::from_hash(i64::MIN)),
                bot: Some(true),
                is_self: Some(false),
            })
        );
    }

    #[tokio::test]
    async fn distinguishes_absent_and_ambient_channel_auth_and_rejects_unknown_kind() {
        let session = session();
        let ambient = PeerInfo::Channel {
            id: 25,
            auth: Some(PeerAuth::default()),
            kind: Some(ChannelKind::Community),
        };
        let absent = PeerInfo::Channel {
            id: 26,
            auth: None,
            kind: None,
        };
        let chat = PeerInfo::Chat { id: 25 };
        session
            .cache_peers(vec![ambient.clone(), absent.clone(), chat.clone()])
            .await
            .unwrap();
        assert_eq!(session.peer(ambient.id()).await.unwrap(), Some(ambient));
        assert_eq!(session.peer(chat.id()).await.unwrap(), Some(chat));
        let id = absent.id();
        assert_eq!(session.peer(id).await.unwrap(), Some(absent.clone()));

        let txn = session.db.begin_write().unwrap();
        let mut bytes = [0; PEER_MAX_BYTES];
        let len = encode_peer(&absent, &mut bytes).len();
        bytes[9] = u8::MAX;
        txn.open_table(PEERS)
            .unwrap()
            .insert(&peer_key(id), &bytes[..len])
            .unwrap();
        txn.commit().unwrap();
        assert!(matches!(
            session.peer(id).await,
            Err(StoreError::Corrupt(_))
        ));
    }
}
