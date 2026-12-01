//! Explicit, durable transfer of application state between migrated chat scopes.
//! Rendering receipts and pending operations always remain in their original scope.
use crate::{
    codec::{
        binary::{self, ArrayRow},
        json_values_equal,
    },
    inbox::Partition,
    model::{Peer, Scope, Target},
    rate::Deadline,
    receipt::{BoundedVec, Protocol},
    scheduler::{DEFAULT_JOBS_PER_SCOPE, Job, Limits, Schedule},
    store::{
        HandoffDestinationRow, HandoffRow, InboxControl, InboxView, OperationId, Record, State,
        StorageBudget, Store, StoreError, WriteDeadline, valid_data_key,
        validate_nested_state_data_value,
    },
    time::Clock,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    ops::ControlFlow,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const MAX_BYTES: usize = 1024 * 1024;
const MAX_DATA_CHANGES: usize = 256;
// Compared with Record -> State -> data, a handoff seed has three more
// parents: Record -> handoff -> outgoing -> Plan -> data_changes -> Set.
const SEED_EXTRA_PARENTS: u8 = 3;
pub const MAX_RECEIPTS: usize = 128;

// Used only for membership, never for wire or application order.
type JobIndex<'a> = HashMap<&'a str, &'a Schedule>;

fn invalid(message: &str) -> StoreError {
    StoreError::Invalid(message.into())
}
fn corrupt() -> StoreError {
    StoreError::Corrupt("invalid chat handoff metadata".into())
}

// Remote projections compare the low byte of the LE count and require zero
// high bytes. Keep the bound representable without truncation.
const _: () = assert!(DEFAULT_JOBS_PER_SCOPE <= u8::MAX as usize);

pub(crate) fn handoff_job_limit(additional: usize) -> Option<u8> {
    DEFAULT_JOBS_PER_SCOPE
        .checked_sub(additional)
        .map(|remaining| remaining as u8)
}

pub(crate) fn check_job_room(inbox: InboxControl, additional: usize) -> Result<(), StoreError> {
    if additional != 0
        && handoff_job_limit(additional).is_none_or(|limit| inbox.job_count > u64::from(limit))
    {
        return Err(StoreError::Capacity);
    }
    Ok(())
}

pub(crate) fn check_single_job(
    control: InboxControl,
    inbox: InboxView<'_>,
    job: &Schedule,
) -> Result<(), StoreError> {
    if inbox.jobs.contains_key(&job.id)
        || control.queued_job_count != 0
            && inbox
                .queue
                .iter()
                .filter_map(|entry| entry.job.as_ref())
                .any(|retained| retained.id == job.id && retained.token == job.token)
    {
        return Err(StoreError::Conflict);
    }
    Ok(())
}

fn migration_peer(scope: &Scope) -> Option<Peer> {
    match scope.target {
        Target::Chat {
            peer,
            thread: None,
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        } => Some(peer),
        _ => None,
    }
}

fn migration_source_group(source: &Scope, destination: &Scope) -> Option<i64> {
    let Some(Peer::Group(group @ 1..)) = migration_peer(source) else {
        return None;
    };
    (source.bot == destination.bot
        && source.owner == destination.owner
        && source.viewport == destination.viewport
        && matches!(migration_peer(destination), Some(Peer::Channel(1..))))
    .then_some(group)
}

pub(crate) fn validate_route(
    id: OperationId,
    protocol: Protocol,
    source: &Scope,
    destination: &Scope,
) -> Result<(), StoreError> {
    source
        .validate()
        .map_err(|_| invalid("invalid handoff source"))?;
    destination
        .validate()
        .map_err(|_| invalid("invalid handoff destination"))?;
    if id.0.is_nil()
        || migration_source_group(source, destination).is_none()
        || (protocol == Protocol::BotApi
            && [&source.target, &destination.target].into_iter().any(|target| {
                !matches!(target, Target::Chat { peer, .. } if peer.bot_api_id().is_some())
            }))
    {
        return Err(invalid("invalid chat migration handoff intent"));
    }
    Ok(())
}

/// One explicit destination data change. JSON null is a value, not a deletion.
#[derive(Clone, Serialize, Deserialize)]
pub enum DataChange {
    Set(#[serde(deserialize_with = "crate::codec::json_value::deserialize")] serde_json::Value),
    Remove,
}

impl PartialEq for DataChange {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Set(a), Self::Set(b)) => json_values_equal(a, b),
            (Self::Remove, Self::Remove) => true,
            (Self::Set(_), Self::Remove) | (Self::Remove, Self::Set(_)) => false,
        }
    }
}

impl Eq for DataChange {}

impl DataChange {
    fn changes(&self, previous: Option<&serde_json::Value>) -> bool {
        match self {
            Self::Set(value) => previous.is_none_or(|stored| !json_values_equal(stored, value)),
            Self::Remove => previous.is_some(),
        }
    }
}

/// IDs are scoped to the original Scope. Reuse the exact plan to resume or replay.
/// Data is an explicit application projection, never a cloned rendering State.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub id: OperationId,
    pub protocol: Protocol,
    pub source: Scope,
    pub destination: Scope,
    pub source_revision: u64,
    /// None requires an absent destination record; Some compares its logical
    /// state revision. Unrelated incoming events need not invalidate the plan.
    pub destination_revision: Option<u64>,
    /// Keys not listed here retain their current destination values.
    #[serde(
        deserialize_with = "crate::codec::deserialize_bounded_unique_map::<_, _, _, MAX_DATA_CHANGES>"
    )]
    pub data_changes: BTreeMap<String, DataChange>,
    /// An explicitly projected workflow to install in a new destination slot.
    pub workflow: Option<(String, crate::workflow::Stored)>,
    /// Fresh explicit schedules. Existing job IDs cannot be overwritten.
    #[serde(with = "plan_jobs")]
    pub jobs: Vec<Schedule>,
}

mod plan_jobs {
    use serde::{Deserializer, Serialize, Serializer, de::DeserializeSeed};

    use crate::{
        receipt::{BoundedSequence, BoundedVec},
        scheduler::{DEFAULT_JOBS_PER_SCOPE, Schedule, StoredSchedule, WireSchedule},
    };

    pub(super) fn serialize<S: Serializer>(
        schedules: &[Schedule],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            schedules.serialize(serializer)
        } else {
            serializer.collect_seq(schedules.iter().map(WireSchedule))
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<Schedule>, D::Error> {
        if de.is_human_readable() {
            BoundedVec::<_, DEFAULT_JOBS_PER_SCOPE>::read(de)
        } else {
            BoundedSequence::new(DEFAULT_JOBS_PER_SCOPE, |StoredSchedule(schedule)| schedule)
                .deserialize(de)
        }
    }
}

impl Plan {
    /// Validate a new proposal against the current calendar rules.
    pub fn validate(&self) -> Result<(), StoreError> {
        validate_route(self.id, self.protocol, &self.source, &self.destination)?;
        self.validate_shape()?;
        binary::serialized_size(self, MAX_BYTES).map_err(plan_encoding_error)?;
        self.validate_entries()?;
        self.validate_new_deadlines()
    }

    fn validate_shape(&self) -> Result<(), StoreError> {
        // The source advances on freeze and must leave room to abort. The
        // destination advances once when it records the installation.
        if self.source_revision.checked_add(2).is_none() || self.installed_revision().is_none() {
            return Err(invalid("chat handoff revision exhausted"));
        }
        if self.jobs.len() > DEFAULT_JOBS_PER_SCOPE
            || self.data_changes.len() > MAX_DATA_CHANGES
            || self
                .workflow
                .as_ref()
                .is_some_and(|(key, stored)| !valid_data_key(key) || !stored.valid_metadata())
        {
            return Err(invalid("invalid chat migration handoff intent"));
        }
        Ok(())
    }

    fn validate_entries(&self) -> Result<Option<JobIndex<'_>>, StoreError> {
        for (key, change) in &self.data_changes {
            if !valid_data_key(key) {
                return Err(invalid("invalid chat migration handoff intent"));
            }
            if let DataChange::Set(value) = change {
                validate_nested_state_data_value(value, SEED_EXTRA_PARENTS)?;
            }
        }
        let limits = Limits::default();
        match self.jobs.as_slice() {
            [] => return Ok(None),
            [job] => {
                job.validate_retained(&limits)?;
                return Ok(None);
            }
            _ => {}
        }
        let mut jobs = JobIndex::with_capacity(self.jobs.len());
        for job in &self.jobs {
            if jobs.insert(job.id.0.as_str(), job).is_some() {
                return Err(invalid("duplicate handoff job ID"));
            }
            job.validate_retained(&limits)?;
        }
        Ok(Some(jobs))
    }

    fn validate_new_deadlines(&self) -> Result<(), StoreError> {
        self.jobs
            .iter()
            .try_for_each(Schedule::validate_calendar_deadline)
    }

    fn installed_revision(&self) -> Option<u64> {
        self.destination_revision.unwrap_or(0).checked_add(1)
    }

    fn receipt(&self, digest: [u8; 32]) -> Result<Receipt, StoreError> {
        Ok(Receipt {
            id: self.id,
            source: self.source.clone(),
            destination: self.destination.clone(),
            digest,
            installed_revision: advance(self.destination_revision.unwrap_or(0))?,
        })
    }

    fn digest(&self, limit: usize) -> Result<[u8; 32], StoreError> {
        binary::digest(self, limit).map_err(plan_encoding_error)
    }
}

fn plan_encoding_error(error: binary::Error) -> StoreError {
    match error {
        binary::Error::Capacity => StoreError::Capacity,
        binary::Error::Nesting => invalid("chat handoff plan exceeds record nesting limit"),
        binary::Error::Allocation => {
            StoreError::Unavailable("allocating chat handoff plan encoding failed".into())
        }
        error => StoreError::Invalid(error.to_string()),
    }
}

/// Durable evidence that the selected data and new schedules were installed once.
/// Later destination revisions may differ; this receipt never reapplies the seed.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub id: OperationId,
    pub source: Scope,
    pub destination: Scope,
    /// SHA-256 of the compact MessagePack plan.
    #[serde(
        serialize_with = "crate::codec::blob::serialize",
        deserialize_with = "crate::codec::blob::deserialize_fixed::<32, _>"
    )]
    pub digest: [u8; 32],
    pub installed_revision: u64,
}

impl Receipt {
    fn validate_identity(&self) -> Result<i64, StoreError> {
        self.source.validate().map_err(|_| corrupt())?;
        self.destination.validate().map_err(|_| corrupt())?;
        if self.id.0.is_nil() || self.installed_revision == 0 {
            return Err(corrupt());
        }
        migration_source_group(&self.source, &self.destination).ok_or_else(corrupt)
    }

    fn matches_plan_header(&self, plan: &Plan) -> bool {
        self.id == plan.id
            && self.source == plan.source
            && self.destination == plan.destination
            && Some(self.installed_revision) == plan.installed_revision()
    }
}

#[derive(Clone, PartialEq)]
struct Outgoing {
    receipt: Arc<Receipt>,
    source_revision: u64,
    // Only a pending install needs the seed and the source's cooldown snapshot.
    pending: Option<PendingInstall>,
}

#[derive(Clone)]
struct PendingInstall {
    plan: Arc<Plan>,
    cooldown: Deadline,
}

impl PartialEq for PendingInstall {
    fn eq(&self, other: &Self) -> bool {
        self.cooldown == other.cooldown
            && (Arc::ptr_eq(&self.plan, &other.plan) || self.plan == other.plan)
    }
}

impl Outgoing {
    fn pending(plan: Arc<Plan>, receipt: Arc<Receipt>, cooldown: Deadline) -> Self {
        Self {
            source_revision: plan.source_revision,
            receipt,
            pending: Some(PendingInstall { plan, cooldown }),
        }
    }

    fn matches_plan(&self, plan: &Plan) -> Result<bool, StoreError> {
        if let Some(pending) = &self.pending {
            return Ok(std::ptr::eq(pending.plan.as_ref(), plan) || pending.plan.as_ref() == plan);
        }
        Ok(self.source_revision == plan.source_revision
            && self.receipt.matches_plan_header(plan)
            && self.receipt.digest == plan.digest(MAX_BYTES)?)
    }
}

impl Serialize for Outgoing {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        let plan = self.pending.as_ref().map(|pending| &pending.plan);
        let cooldown = self.pending.as_ref().map(|pending| pending.cooldown);
        if !serializer.is_human_readable() {
            return (&self.receipt, self.source_revision, plan, cooldown).serialize(serializer);
        }

        // Keep the plan at the same depth as the receipt. An extra wrapper
        // would make some admissible plans too deep to export in an archive.
        let mut fields = serializer.serialize_struct("Outgoing", 4)?;
        fields.serialize_field("receipt", &self.receipt)?;
        fields.serialize_field("source_revision", &self.source_revision)?;
        fields.serialize_field("plan", &plan)?;
        fields.serialize_field("cooldown", &cooldown)?;
        fields.end()
    }
}

impl<'de> Deserialize<'de> for Outgoing {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            receipt: Receipt,
            source_revision: u64,
            #[serde(deserialize_with = "serde::Deserialize::deserialize")]
            plan: Option<Arc<Plan>>,
            #[serde(deserialize_with = "serde::Deserialize::deserialize")]
            cooldown: Option<Deadline>,
        }

        let (receipt, source_revision, plan, cooldown) = if de.is_human_readable() {
            let Wire {
                receipt,
                source_revision,
                plan,
                cooldown,
            } = crate::model::deserialize_tagged_map(de)?;
            (receipt, source_revision, plan, cooldown)
        } else {
            let ArrayRow(row) = ArrayRow::deserialize(de)?;
            row
        };
        let pending = match (plan, cooldown) {
            (Some(plan), Some(cooldown)) => Some(PendingInstall { plan, cooldown }),
            (None, None) => None,
            _ => return Err(serde::de::Error::custom(corrupt())),
        };
        let validate = || {
            if source_revision.checked_add(2).is_none() {
                return Err(corrupt());
            }
            if let Some(PendingInstall { plan, .. }) = &pending {
                if source_revision != plan.source_revision || !receipt.matches_plan_header(plan) {
                    return Err(corrupt());
                }
                validate_route(plan.id, plan.protocol, &plan.source, &plan.destination)?;
                plan.validate_shape()?;
                if plan.digest(MAX_BYTES)? != receipt.digest {
                    return Err(corrupt());
                }
                plan.validate_entries()?;
            } else {
                receipt.validate_identity()?;
            }
            Ok::<(), StoreError>(())
        };
        validate().map_err(|_| serde::de::Error::custom(corrupt()))?;
        Ok(Self {
            receipt: Arc::new(receipt),
            source_revision,
            pending,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Aborted {
    id: OperationId,
    #[serde(
        serialize_with = "crate::codec::blob::serialize",
        deserialize_with = "crate::codec::blob::deserialize_fixed::<32, _>"
    )]
    digest: [u8; 32],
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Installed {
    id: OperationId,
    source_group: i64,
    #[serde(
        serialize_with = "crate::codec::blob::serialize",
        deserialize_with = "crate::codec::blob::deserialize_fixed::<32, _>"
    )]
    digest: [u8; 32],
    revision: u64,
}

impl Installed {
    fn key(&self) -> (OperationId, i64) {
        (self.id, self.source_group)
    }
}

// All migrations into one destination share its bot, owner and viewport.
// The source is identified relative to that scope by its bare group ID.
#[derive(Clone, PartialEq, Eq)]
struct Incoming {
    destination: Scope,
    receipts: Vec<Installed>,
    latest_revision: u64,
}

impl Serialize for Incoming {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        if !serializer.is_human_readable() {
            return (&self.destination, compact::History(&self.receipts)).serialize(serializer);
        }
        let mut fields = serializer.serialize_struct("Incoming", 2)?;
        fields.serialize_field("destination", &self.destination)?;
        fields.serialize_field("receipts", &self.receipts)?;
        fields.end()
    }
}

impl<'de> Deserialize<'de> for Incoming {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            destination: Scope,
            #[serde(deserialize_with = "BoundedVec::<Installed, MAX_RECEIPTS>::read")]
            receipts: Vec<Installed>,
        }

        let (destination, receipts) = if de.is_human_readable() {
            let Wire {
                destination,
                receipts,
            } = crate::model::deserialize_tagged_map(de)?;
            (destination, receipts)
        } else {
            #[derive(Deserialize)]
            struct Row(
                Scope,
                #[serde(deserialize_with = "compact::installed")] Vec<Installed>,
            );
            let ArrayRow(Row(destination, receipts)) = ArrayRow::deserialize(de)?;
            (destination, receipts)
        };
        let bad = || serde::de::Error::custom(corrupt());
        destination.validate().map_err(|_| bad())?;
        if receipts.is_empty()
            || !matches!(migration_peer(&destination), Some(Peer::Channel(1..)))
            || !receipts.is_sorted_by(|a, b| a.key() < b.key())
        {
            return Err(bad());
        }
        // Install revisions and receipt keys are ordered independently. Check
        // revision uniqueness once, without allocating a second index.
        let mut scratch = [0; MAX_RECEIPTS];
        let revisions = &mut scratch[..receipts.len()];
        for (receipt, revision) in receipts.iter().zip(revisions.iter_mut()) {
            if receipt.id.0.is_nil() || receipt.source_group <= 0 || receipt.revision == 0 {
                return Err(bad());
            }
            *revision = receipt.revision;
        }
        revisions.sort_unstable();
        if !revisions.is_sorted_by(|a, b| a < b) {
            return Err(bad());
        }
        Ok(Self {
            destination,
            receipts,
            latest_revision: *revisions.last().expect("nonempty checked history"),
        })
    }
}

impl Incoming {
    fn index(&self, key: (OperationId, i64)) -> Result<usize, usize> {
        self.receipts.binary_search_by_key(&key, Installed::key)
    }
}

/// Record-level control state: application/render saves cannot discard the fence.
#[derive(Clone, Default, PartialEq)]
pub struct Metadata {
    outgoing: Option<Outgoing>,
    incoming: Option<Arc<Incoming>>,
    aborted: Vec<Aborted>,
}

impl Serialize for Metadata {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        if !serializer.is_human_readable() {
            return (
                &self.outgoing,
                &self.incoming,
                compact::History(&self.aborted),
            )
                .serialize(serializer);
        }
        let mut fields = serializer.serialize_struct("Metadata", 3)?;
        fields.serialize_field("outgoing", &self.outgoing)?;
        fields.serialize_field("incoming", &self.incoming)?;
        fields.serialize_field("aborted", &self.aborted)?;
        fields.end()
    }
}

impl<'de> Deserialize<'de> for Metadata {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            #[serde(deserialize_with = "serde::Deserialize::deserialize")]
            outgoing: Option<Outgoing>,
            #[serde(deserialize_with = "serde::Deserialize::deserialize")]
            incoming: Option<Arc<Incoming>>,
            #[serde(deserialize_with = "BoundedVec::<Aborted, MAX_RECEIPTS>::read")]
            aborted: Vec<Aborted>,
        }

        let (outgoing, incoming, aborted) = if de.is_human_readable() {
            let Wire {
                outgoing,
                incoming,
                aborted,
            } = crate::model::deserialize_tagged_map(de)?;
            (outgoing, incoming, aborted)
        } else {
            #[derive(Deserialize)]
            struct Row(
                Option<Outgoing>,
                Option<Arc<Incoming>>,
                #[serde(deserialize_with = "compact::aborted")] Vec<Aborted>,
            );
            let ArrayRow(Row(outgoing, incoming, aborted)) = ArrayRow::deserialize(de)?;
            (outgoing, incoming, aborted)
        };
        // A positive group can be a source or a channel can be a destination;
        // no scope can have both kinds of history.
        if incoming.is_some() && (outgoing.is_some() || !aborted.is_empty())
            || !aborted.is_sorted_by(|a, b| a.id < b.id)
            || aborted.iter().any(|receipt| receipt.id.0.is_nil())
            || outgoing.as_ref().is_some_and(|o| {
                aborted
                    .binary_search_by_key(&o.receipt.id, |receipt| receipt.id)
                    .is_ok()
            })
        {
            return Err(serde::de::Error::custom(corrupt()));
        }
        Ok(Self {
            outgoing,
            incoming,
            aborted,
        })
    }
}

mod compact {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeSeed};

    use super::{Aborted, ArrayRow, Installed, MAX_RECEIPTS, OperationId};
    use crate::receipt::BoundedSequence;

    struct DigestRef<'a>(&'a [u8; 32]);

    impl Serialize for DigestRef<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_bytes(self.0)
        }
    }

    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Digest(
        #[serde(deserialize_with = "crate::codec::blob::deserialize_fixed::<32, _>")] [u8; 32],
    );

    pub(super) struct History<'a, T>(pub(super) &'a [T]);

    impl Serialize for History<'_, Installed> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_seq(self.0.iter().map(|row| {
                (
                    row.id,
                    row.source_group,
                    DigestRef(&row.digest),
                    row.revision,
                )
            }))
        }
    }

    impl Serialize for History<'_, Aborted> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_seq(self.0.iter().map(|row| (row.id, DigestRef(&row.digest))))
        }
    }

    pub(super) fn installed<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<Installed>, D::Error> {
        BoundedSequence::new(
            MAX_RECEIPTS,
            |ArrayRow((id, source_group, Digest(digest), revision))| Installed {
                id,
                source_group,
                digest,
                revision,
            },
        )
        .deserialize(de)
    }

    pub(super) fn aborted<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<Aborted>, D::Error> {
        BoundedSequence::new(
            MAX_RECEIPTS,
            |ArrayRow((id, Digest(digest))): ArrayRow<(OperationId, Digest)>| Aborted {
                id,
                digest,
            },
        )
        .deserialize(de)
    }
}

impl Metadata {
    pub(crate) fn is_frozen(&self) -> bool {
        self.outgoing.is_some()
    }

    fn aborted_index(&self, id: OperationId) -> Result<usize, usize> {
        self.aborted.binary_search_by_key(&id, |receipt| receipt.id)
    }

    fn aborted(&self, id: OperationId) -> Option<&Aborted> {
        self.aborted_index(id)
            .ok()
            .map(|index| &self.aborted[index])
    }

    fn incoming_is_full(&self) -> bool {
        self.incoming
            .as_ref()
            .is_some_and(|history| history.receipts.len() == MAX_RECEIPTS)
    }

    pub(crate) fn record_install(&mut self, receipt: &Receipt) -> Result<(), StoreError> {
        let entry = Installed {
            id: receipt.id,
            source_group: receipt.validate_identity()?,
            digest: receipt.digest,
            revision: receipt.installed_revision,
        };
        if let Some(history) = &mut self.incoming {
            if history.destination != receipt.destination {
                return Err(corrupt());
            }
            let Err(index) = history.index(entry.key()) else {
                return Err(StoreError::Conflict);
            };
            if history.receipts.len() >= MAX_RECEIPTS {
                return Err(StoreError::Capacity);
            }
            if entry.revision <= history.latest_revision {
                return Err(invalid("handoff receipt must advance the install revision"));
            }
            let history = Arc::make_mut(history);
            history.receipts.insert(index, entry);
            history.latest_revision = entry.revision;
        } else {
            self.incoming = Some(Arc::new(Incoming {
                destination: receipt.destination.clone(),
                receipts: vec![entry],
                latest_revision: entry.revision,
            }));
        }
        Ok(())
    }

    pub(crate) fn validate_install(
        &self,
        scope: &Scope,
        revision: u64,
        prior: &Self,
    ) -> Result<(), StoreError> {
        self.validate_record(scope, revision)?;
        let previous = prior
            .incoming
            .as_ref()
            .map_or(&[][..], |history| history.receipts.as_slice());
        if let Some(history) = &self.incoming
            && history.latest_revision == revision
            && self.aborted == prior.aborted
            && let Some(index) = history
                .receipts
                .iter()
                .position(|entry| entry.revision == revision)
            && is_single_insertion(previous, &history.receipts, index)
        {
            return Ok(());
        }
        Err(invalid(
            "handoff install must append exactly one receipt at the new revision",
        ))
    }

    pub(crate) fn validate_source_transition(&self, prior: &Self) -> Result<(), StoreError> {
        let preserves_history = self.incoming == prior.incoming;
        let valid = match (&prior.outgoing, &self.outgoing) {
            (None, Some(next)) => {
                next.pending.is_some()
                    && self.aborted == prior.aborted
                    && prior.aborted(next.receipt.id).is_none()
            }
            (Some(old), Some(next)) => {
                old.pending.is_some()
                    && next.pending.is_none()
                    && next.receipt == old.receipt
                    && next.source_revision == old.source_revision
                    && self.aborted == prior.aborted
            }
            (Some(old), None) if old.pending.is_some() => {
                let id = old.receipt.id;
                self.aborted_index(id).is_ok_and(|index| {
                    self.aborted[index].digest == old.receipt.digest
                        && is_single_insertion(&prior.aborted, &self.aborted, index)
                })
            }
            _ => false,
        };
        if preserves_history && valid {
            Ok(())
        } else {
            Err(invalid(
                "handoff transition must preserve prior receipts and operation identity",
            ))
        }
    }

    pub(crate) fn is_pending(&self) -> bool {
        self.outgoing
            .as_ref()
            .is_some_and(|outgoing| outgoing.pending.is_some())
    }

    pub(crate) fn validate_record(&self, scope: &Scope, current: u64) -> Result<(), StoreError> {
        self.validate_scope(scope)?;
        // Freezing advances the source revision once. Confirmation and
        // retired-source maintenance do not change application state.
        if self.outgoing.as_ref().is_some_and(|outgoing| {
            outgoing.source_revision.checked_add(1) != Some(current)
                || (outgoing.pending.is_some() && self.aborted.len() >= MAX_RECEIPTS)
        }) || self
            .incoming
            .as_ref()
            .is_some_and(|history| history.latest_revision > current)
        {
            return Err(corrupt());
        }
        Ok(())
    }

    pub(crate) fn validate_frozen_cooldown(&self, cooldown: Deadline) -> Result<(), StoreError> {
        if self
            .outgoing
            .as_ref()
            .and_then(|outgoing| outgoing.pending.as_ref())
            .is_some_and(|pending| pending.cooldown != cooldown)
        {
            return Err(corrupt());
        }
        Ok(())
    }

    fn validate_scope(&self, scope: &Scope) -> Result<(), StoreError> {
        if self
            .outgoing
            .as_ref()
            .is_some_and(|outgoing| outgoing.receipt.source != *scope)
            || self
                .incoming
                .as_ref()
                .is_some_and(|history| history.destination != *scope)
            || !self.aborted.is_empty() && !matches!(migration_peer(scope), Some(Peer::Group(1..)))
        {
            return Err(corrupt());
        }
        Ok(())
    }
    pub(crate) fn require_available(&self, scope: &Scope) -> Result<(), StoreError> {
        self.validate_scope(scope)?;
        if self.outgoing.is_some() {
            Err(StoreError::ScopeHandoff)
        } else {
            Ok(())
        }
    }
    pub(crate) fn completed_receipt(
        &self,
        scope: &Scope,
        id: OperationId,
        state_revision: u64,
    ) -> Result<Receipt, StoreError> {
        // Maintenance must name the exact handoff that permanently retired this source.
        self.validate_record(scope, state_revision)?;
        let outgoing = self
            .outgoing
            .as_ref()
            .filter(|outgoing| outgoing.receipt.id == id && outgoing.pending.is_none())
            .ok_or(StoreError::Conflict)?;
        Ok(outgoing.receipt.as_ref().clone())
    }
    fn incoming(&self, expected: &Receipt, state_revision: u64) -> Result<bool, StoreError> {
        let Some(history) = &self.incoming else {
            return Ok(false);
        };
        if history.destination != expected.destination || history.latest_revision > state_revision {
            return Err(corrupt());
        }
        let group =
            migration_source_group(&expected.source, &history.destination).ok_or_else(corrupt)?;
        let Ok(index) = history.index((expected.id, group)) else {
            return Ok(false);
        };
        let receipt = &history.receipts[index];
        if receipt.digest != expected.digest {
            return Err(StoreError::Conflict);
        }
        if receipt.revision != expected.installed_revision {
            return Err(corrupt());
        }
        Ok(true)
    }
}

fn is_single_insertion<T: PartialEq>(prior: &[T], next: &[T], index: usize) -> bool {
    next.len() == prior.len() + 1
        && prior[..index] == next[..index]
        && prior[index..] == next[index + 1..]
}

#[derive(Clone, PartialEq)]
pub enum Status {
    /// The shared plan can resume a freeze without copying the seed data.
    Frozen(Arc<Plan>),
    /// The original scope is retired. The receipt outlives the install payload.
    Complete(Arc<Receipt>),
    Aborted {
        digest: [u8; 32],
    },
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Rate(#[from] crate::rate::Error),
    #[error("chat handoff storage access cancelled")]
    Cancelled,
    #[error("chat handoff source does not exist")]
    Missing,
    #[error("chat handoff was explicitly aborted; use a new ID and a fresh source revision")]
    Aborted,
}
#[derive(Debug, Clone)]
pub struct Config {
    /// Per-phase storage budget, including retries of that phase.
    pub io_timeout: Duration,
    /// Compact MessagePack byte limit for new freezes, not for replay.
    pub max_plan_bytes: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            io_timeout: Duration::from_secs(5),
            max_plan_bytes: 256 * 1024,
        }
    }
}

struct Destination {
    row: HandoffRow,
    state: State,
    inbox: Option<Partition>,
}

pub struct Journal {
    store: Arc<dyn Store>,
    config: Config,
    clock: Clock,
    rate: crate::rate::RateController,
}
impl Journal {
    pub fn new(store: Arc<dyn Store>, config: Config) -> Result<Self, Error> {
        if config.max_plan_bytes == 0
            || config.max_plan_bytes > MAX_BYTES
            || config.io_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.io_timeout)
                .is_none()
        {
            return Err(invalid("invalid handoff journal bounds").into());
        }
        let rate = crate::rate::RateController::persistent(store.clone())
            .with_io_timeout(config.io_timeout)?;
        Ok(Self {
            store,
            config,
            clock: Clock::new(),
            rate,
        })
    }
    fn storage_budget(&self) -> Result<StorageBudget, StoreError> {
        StorageBudget::new(
            self.config.io_timeout,
            "chat handoff storage access timed out",
        )
    }

    async fn prepare_destination<'plan>(
        &self,
        plan: &'plan Plan,
        receipt: &Receipt,
        jobs: &mut Option<JobIndex<'plan>>,
        budget: StorageBudget,
        cancel: &CancellationToken,
    ) -> Result<ControlFlow<(), Option<Destination>>, Error> {
        loop {
            let now_ms = self.clock.now();
            let candidate = budget
                .read_cancellable(
                    self.store.load_handoff_destination(
                        &plan.destination,
                        plan.destination_revision,
                        plan.jobs.len(),
                        now_ms,
                    ),
                    cancel,
                    || Error::Cancelled,
                )
                .await?;
            let Some(HandoffDestinationRow { row, bodies }) = candidate else {
                return if plan.destination_revision.is_none() {
                    Ok(ControlFlow::Continue(None))
                } else {
                    Err(StoreError::Conflict.into())
                };
            };
            if row.handoff.incoming(receipt, row.control.state_revision)? {
                return Ok(ControlFlow::Break(()));
            }
            if !row
                .control
                .matches_handoff_destination(plan.destination_revision)
            {
                return Err(StoreError::Conflict.into());
            }
            if let Some(until_ms) = row.control.handoff_busy_until(now_ms) {
                if until_ms > self.clock.now() {
                    return Err(StoreError::Busy { until_ms }.into());
                }
                // The lease expired while the read was in flight. Ask for
                // the bodies using a fresh cutoff, under the same budget.
                continue;
            }
            check_job_room(row.control.inbox, plan.jobs.len())?;
            let bodies = bodies.ok_or_else(corrupt)?;
            let destination = Destination {
                row,
                state: bodies.state,
                inbox: bodies.inbox,
            };
            Self::destination_ready(&destination, plan, jobs)?;
            return Ok(ControlFlow::Continue(Some(destination)));
        }
    }

    async fn read_handoff(
        &self,
        scope: &Scope,
        cancel: &CancellationToken,
    ) -> Result<Option<HandoffRow>, Error> {
        scope
            .validate()
            .map_err(|_| invalid("invalid handoff scope"))?;
        self.storage_budget()?
            .read_cancellable(self.store.load_handoff(scope), cancel, || Error::Cancelled)
            .await
    }

    pub async fn inspect(
        &self,
        source: &Scope,
        id: OperationId,
        cancel: &CancellationToken,
    ) -> Result<Option<Status>, Error> {
        if id.0.is_nil() {
            return Err(invalid("invalid handoff ID").into());
        }
        let Some(row) = self.read_handoff(source, cancel).await? else {
            return Ok(None);
        };
        let status = match row.handoff {
            Metadata {
                outgoing: Some(outgoing),
                ..
            } if outgoing.receipt.id == id => Some(match outgoing.pending {
                Some(pending) => Status::Frozen(pending.plan),
                None => Status::Complete(outgoing.receipt),
            }),
            handoff => handoff
                .aborted(id)
                .map(|r| Status::Aborted { digest: r.digest }),
        };
        Ok(status)
    }
    fn source_ready(&self, source: &HandoffRow, plan: &Plan, now: u64) -> Result<(), StoreError> {
        let control = source.control;
        if let Some(until_ms) = control.handoff_busy_until(now) {
            return Err(StoreError::Busy { until_ms });
        }
        if control.state_revision != plan.source_revision {
            return Err(StoreError::Conflict);
        }
        // Freeze and confirmation each advance the version. Later old-scope
        // writes must leave the last version for settling this handoff.
        advance(advance(control.version)?)?;
        advance(control.fence)?;
        advance(control.inbox.fence)?;
        control.require_handoff_safe()?;
        if source.handoff.aborted.len() >= MAX_RECEIPTS {
            return Err(StoreError::Capacity);
        }
        Ok(())
    }
    fn destination_ready<'plan>(
        record: &Destination,
        plan: &'plan Plan,
        jobs: &mut Option<JobIndex<'plan>>,
    ) -> Result<(), StoreError> {
        let control = record.row.control;
        advance(control.version)?;
        advance(control.fence)?;
        advance(control.inbox.fence)?;
        if plan
            .workflow
            .as_ref()
            .is_some_and(|(key, _)| record.state.workflows.contains_key(key))
        {
            return Err(StoreError::Conflict);
        }
        if record.row.handoff.incoming_is_full() {
            return Err(StoreError::Capacity);
        }
        if !plan.jobs.is_empty() {
            let inbox = InboxView::from(record.inbox.as_ref().ok_or_else(corrupt)?);
            if control.inbox.job_count != 0 || control.inbox.queued_job_count != 0 {
                if let [job] = plan.jobs.as_slice() {
                    check_single_job(control.inbox, inbox, job)?;
                } else if plan.jobs.iter().any(|job| inbox.jobs.contains_key(&job.id)) {
                    return Err(StoreError::Conflict);
                } else if control.inbox.queued_job_count != 0 {
                    let jobs = jobs.get_or_insert_with(|| {
                        // Resumed plans already passed entry validation.
                        plan.jobs
                            .iter()
                            .map(|job| (job.id.0.as_str(), job))
                            .collect()
                    });
                    if inbox
                        .queue
                        .iter()
                        .filter_map(|entry| entry.job.as_ref())
                        .any(|job| {
                            jobs.get(job.id.0.as_str())
                                .is_some_and(|candidate| candidate.token == job.token)
                        })
                    {
                        return Err(StoreError::Conflict);
                    }
                }
            }
        }
        if record.state.generation == u64::MAX
            && (!plan.jobs.is_empty()
                || plan.workflow.is_some()
                || plan
                    .data_changes
                    .iter()
                    .any(|(key, change)| change.changes(record.state.data.get(key))))
        {
            return Err(invalid("handoff destination generation exhausted"));
        }
        Ok(())
    }
    /// Freeze the original scope, install the explicitly selected data/jobs once,
    /// then confirm the handoff. Concurrent runs and uncertain storage writes are
    /// resumed with the same plan. No Telegram request is made by this operation.
    pub async fn run(&self, plan: &Plan, cancel: &CancellationToken) -> Result<Receipt, Error> {
        validate_route(plan.id, plan.protocol, &plan.source, &plan.destination)?;
        let source = self
            .read_handoff(&plan.source, cancel)
            .await?
            .ok_or(Error::Missing)?;
        if let Some(aborted) = source.handoff.aborted(plan.id) {
            return Err(if aborted.digest == plan.digest(MAX_BYTES)? {
                Error::Aborted
            } else {
                StoreError::Conflict.into()
            });
        }
        let (expected, frozen, prepared_destination, jobs) = if let Some(outgoing) =
            &source.handoff.outgoing
        {
            if !outgoing.matches_plan(plan)? {
                return Err(StoreError::Conflict.into());
            }
            let expected = outgoing.receipt.as_ref().clone();
            if outgoing.pending.is_none() {
                return Ok(expected);
            }
            (expected, source, None, None)
        } else {
            plan.validate_shape()?;
            let digest = plan.digest(self.config.max_plan_bytes)?;
            let mut jobs = plan.validate_entries()?;
            // Only a new freeze interprets the selected instants under the
            // current rules. A durable plan has already fixed those instants.
            plan.validate_new_deadlines()?;
            self.source_ready(&source, plan, self.clock.now())?;
            let expected = plan.receipt(digest)?;
            let ControlFlow::Continue(destination) = self
                .prepare_destination(plan, &expected, &mut jobs, self.storage_budget()?, cancel)
                .await?
            else {
                // The install raced our source read. Confirm against a fresh source.
                drop(source);
                return self.confirm(expected, None, cancel).await;
            };
            let Some(frozen) = self.freeze_source(source, plan, &expected, cancel).await? else {
                return Ok(expected);
            };
            (expected, frozen, Some(destination), jobs)
        };
        self.install(
            plan,
            jobs,
            &expected,
            frozen.control.cooldown_until,
            prepared_destination,
            cancel,
        )
        .await?;
        self.confirm(expected, Some(frozen), cancel).await
    }

    // A competing runner may already have confirmed without our write.
    async fn freeze_source(
        &self,
        source: HandoffRow,
        plan: &Plan,
        receipt: &Receipt,
        cancel: &CancellationToken,
    ) -> Result<Option<HandoffRow>, Error> {
        let budget = self.storage_budget()?;
        let deadline = Some(WriteDeadline::proposal(&self.clock, budget.cutoff()));
        let store = &self.store;
        let mut prepared = Some(source);
        let mut pending_plan = None;
        let mut pending_receipt = None;
        for _ in 0..64 {
            check_storage(cancel, budget)?;
            let mut row = if let Some(prepared) = prepared.take() {
                prepared
            } else {
                let source = budget
                    .read_cancellable(store.load_handoff(&plan.source), cancel, || {
                        Error::Cancelled
                    })
                    .await?
                    .ok_or(StoreError::Conflict)?;
                if let Some(aborted) = source.handoff.aborted(plan.id) {
                    return Err(if aborted.digest == receipt.digest {
                        Error::Aborted
                    } else {
                        StoreError::Conflict.into()
                    });
                }
                if let Some(current) = &source.handoff.outgoing {
                    if current.receipt.as_ref() != receipt {
                        return Err(StoreError::Conflict.into());
                    }
                    return Ok(if current.pending.is_some() {
                        Some(source)
                    } else {
                        None
                    });
                }
                self.source_ready(&source, plan, self.clock.now())?;
                source
            };
            let outgoing = Outgoing::pending(
                Arc::clone(pending_plan.get_or_insert_with(|| Arc::new(plan.clone()))),
                Arc::clone(pending_receipt.get_or_insert_with(|| Arc::new(receipt.clone()))),
                row.control.cooldown_until,
            );
            let handoff = Metadata {
                outgoing: Some(outgoing.clone()),
                ..row.handoff.clone()
            };
            check_storage(cancel, budget)?;
            let cas = store.compare_exchange_handoff(&plan.source, &row, handoff, deadline);
            match budget.acknowledge(cas).await {
                Ok(Some(control)) => {
                    // A late acknowledgement proves the freeze, not authority to install.
                    check_storage(cancel, budget)?;
                    row.control = control;
                    row.handoff.outgoing = Some(outgoing);
                    return Ok(Some(row));
                }
                Ok(None) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    async fn confirm(
        &self,
        receipt: Receipt,
        prepared: Option<HandoffRow>,
        cancel: &CancellationToken,
    ) -> Result<Receipt, Error> {
        self.settle_source(&receipt.source, prepared, cancel, |handoff| {
            let outgoing = handoff.outgoing.as_mut().ok_or(StoreError::Conflict)?;
            if outgoing.receipt.as_ref() != &receipt {
                return Err(StoreError::Conflict);
            }
            Ok(outgoing.pending.take().is_some())
        })
        .await?;
        Ok(receipt)
    }

    async fn settle_source(
        &self,
        scope: &Scope,
        mut prepared: Option<HandoffRow>,
        cancel: &CancellationToken,
        mut settle: impl FnMut(&mut Metadata) -> Result<bool, StoreError>,
    ) -> Result<(), Error> {
        let budget = self.storage_budget()?;
        let deadline = Some(WriteDeadline::proposal(&self.clock, budget.cutoff()));
        let store = &self.store;
        for _ in 0..64 {
            check_storage(cancel, budget)?;
            let row = if let Some(row) = prepared.take() {
                row
            } else {
                budget
                    .read_cancellable(store.load_handoff(scope), cancel, || Error::Cancelled)
                    .await?
                    .ok_or(StoreError::Conflict)?
            };
            let mut handoff = row.handoff.clone();
            if !settle(&mut handoff)? {
                return check_storage(cancel, budget);
            }
            check_storage(cancel, budget)?;
            let cas = store.compare_exchange_handoff(scope, &row, handoff, deadline);
            // Once submitted, keep a definite response even if cancelled.
            match budget.acknowledge(cas).await {
                Ok(Some(_)) => return Ok(()),
                Ok(None) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    async fn install<'plan>(
        &self,
        plan: &'plan Plan,
        mut jobs: Option<JobIndex<'plan>>,
        receipt: &Receipt,
        source_cooldown: Deadline,
        mut prepared: Option<Option<Destination>>,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        let budget = self.storage_budget()?;
        let write_deadline = Some(WriteDeadline::proposal(&self.clock, budget.cutoff()));
        let store = &self.store;
        let mut published = Deadline::default();
        for _ in 0..64 {
            check_storage(cancel, budget)?;
            let old = if let Some(prepared) = prepared.take() {
                prepared
            } else {
                let ControlFlow::Continue(destination) = self
                    .prepare_destination(plan, receipt, &mut jobs, budget, cancel)
                    .await?
                else {
                    return check_storage(cancel, budget);
                };
                destination
            };
            let deadline = old.as_ref().map_or(source_cooldown, |r| {
                source_cooldown.max(r.state.cooldown_until)
            });
            if deadline > published && deadline.as_millis() > u128::from(self.clock.now()) {
                check_storage(cancel, budget)?;
                // Publish any outstanding source/destination flood debt
                // before installing new jobs.
                self.rate.restore(plan.source.bot, deadline);
                self.rate
                    .publish_before(plan.source.bot, cancel, Some(budget.cutoff()))
                    .await?;
                published = deadline;
            }
            let (expected, mut state, inbox) = old.map_or_else(
                || (None, State::default(), None),
                |destination| (Some(destination.row), destination.state, destination.inbox),
            );
            let mut handoff = expected
                .as_ref()
                .map_or_else(Metadata::default, |row| row.handoff.clone());
            state.cooldown_until = deadline;
            let mut changed = !plan.jobs.is_empty();
            for (key, change) in &plan.data_changes {
                match change {
                    DataChange::Set(value) => match state.data.get_mut(key) {
                        Some(stored) if !json_values_equal(stored, value) => {
                            stored.clone_from(value);
                            changed = true;
                        }
                        Some(_) => {}
                        None => {
                            state.data.insert(key.clone(), value.clone());
                            changed = true;
                        }
                    },
                    DataChange::Remove => changed |= state.data.remove(key).is_some(),
                }
            }
            if let Some((key, stored)) = &plan.workflow {
                state.workflows.insert(key.clone(), stored.clone());
                changed = true;
            }
            if changed {
                state.generation = state
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| invalid("handoff destination generation exhausted"))?;
            }
            handoff.record_install(receipt)?;
            let install_jobs = |mut inbox: Partition| -> Result<Partition, StoreError> {
                inbox.fence = advance(inbox.fence)?;
                inbox.lease = None;
                // Preflight checked these keys and any retained occurrences.
                inbox.jobs.extend(
                    plan.jobs
                        .iter()
                        .map(|schedule| (schedule.id.clone(), Job::scheduled(schedule))),
                );
                Ok(inbox)
            };
            let written = if let Some(expected) = &expected {
                let inbox = inbox.map(install_jobs).transpose()?;
                check_storage(cancel, budget)?;
                let cas = store.compare_exchange_handoff_install(
                    &plan.destination,
                    expected,
                    state,
                    inbox,
                    handoff,
                    write_deadline,
                );
                budget.acknowledge(cas).await
            } else {
                let next = Record {
                    version: 0,
                    state_revision: receipt.installed_revision,
                    fence: 1,
                    lease: None,
                    state,
                    inbox: install_jobs(Partition::default())?,
                    handoff,
                };
                check_storage(cancel, budget)?;
                budget
                    .acknowledge(store.compare_exchange(
                        &plan.destination,
                        None,
                        &next,
                        write_deadline,
                    ))
                    .await
            };
            // Cancellation stops the next phase, not an install already submitted.
            match written {
                Ok(true) => return check_storage(cancel, budget),
                Ok(false) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }
    /// Explicit recovery only: first quiesce EVERY runner for this handoff,
    /// including timed-out/dropped storage futures and workers in other processes.
    /// Absence at the destination is not proof while an install can still commit.
    /// An installed seed can never be aborted or removed by this method.
    pub async fn abort(
        &self,
        source: &Scope,
        id: OperationId,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        if id.0.is_nil() {
            return Err(invalid("invalid handoff ID").into());
        }
        let row = self
            .read_handoff(source, cancel)
            .await?
            .ok_or(Error::Missing)?;
        if row.handoff.aborted(id).is_some() {
            return Ok(());
        }
        let outgoing = row
            .handoff
            .outgoing
            .as_ref()
            .filter(|o| o.receipt.id == id && o.pending.is_some())
            .ok_or(StoreError::Conflict)?;
        let digest = outgoing.receipt.digest;
        if let Some(destination) = self
            .read_handoff(&outgoing.receipt.destination, cancel)
            .await?
            && destination
                .handoff
                .incoming(&outgoing.receipt, destination.control.state_revision)?
        {
            return Err(StoreError::Conflict.into());
        }
        self.settle_source(source, Some(row), cancel, |handoff| {
            let index = match handoff.aborted_index(id) {
                Ok(index) if handoff.aborted[index].digest == digest => return Ok(false),
                Ok(_) => return Err(StoreError::Conflict),
                Err(index) => index,
            };
            if !handoff.outgoing.as_ref().is_some_and(|o| {
                o.pending.is_some() && o.receipt.id == id && o.receipt.digest == digest
            }) {
                return Err(StoreError::Conflict);
            }
            handoff.aborted.insert(index, Aborted { id, digest });
            handoff.outgoing = None;
            Ok(true)
        })
        .await
    }
}

fn check_storage(cancel: &CancellationToken, budget: StorageBudget) -> Result<(), Error> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(budget.check()?)
}

fn advance(value: u64) -> Result<u64, StoreError> {
    value
        .checked_add(1)
        .ok_or_else(|| invalid("handoff revision or fence exhausted"))
}
crate::stars::redacted!(DataChange, Plan, Receipt, Outgoing, Metadata, Status);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event::{Envelope, Event, EventId},
        inbox::Inbox,
        model::BotId,
        scheduler::JobId,
        store::{
            InboxRow, Lease, LeaseToken, MemoryStore, Page, ReadyCursor, ReadyPage, RecordControl,
            RecordUpdate, Repository, StateRow,
        },
    };
    use tokio::sync::Notify;
    use uuid::Uuid;

    fn plan(destination_revision: Option<u64>) -> Plan {
        let scope = |peer| Scope {
            bot: BotId(1),
            target: Target::Chat {
                peer,
                thread: None,
                business_connection: None,
                direct_topic: None,
                native_topic: None,
            },
            owner: None,
            viewport: "main".into(),
        };
        Plan {
            id: OperationId(Uuid::from_u128(1)),
            protocol: Protocol::BotApi,
            source: scope(Peer::Group(2)),
            destination: scope(Peer::Channel(3)),
            source_revision: 0,
            destination_revision,
            data_changes: BTreeMap::new(),
            workflow: None,
            jobs: Vec::new(),
        }
    }

    fn assert_wire_cardinality<T>(value: &T, valid: bool)
    where
        T: Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let text = serde_json::to_vec(value).unwrap();
        let mut compact = Vec::new();
        binary::append(value, &mut compact, MAX_BYTES).unwrap();
        if valid {
            assert_eq!(&serde_json::from_slice::<T>(&text).unwrap(), value);
            assert_eq!(&binary::decode::<T>(&compact).unwrap(), value);
        } else {
            assert!(
                serde_json::from_slice::<T>(&text)
                    .unwrap_err()
                    .to_string()
                    .contains("item limit")
            );
            assert!(matches!(
                binary::decode::<T>(&compact),
                Err(binary::Error::Invalid)
            ));
        }
    }

    #[test]
    fn wire_collection_limits_match_handoff_admission() {
        use crate::scheduler::{Calendar, Weekday};

        let mut plan = plan(None);
        let rule =
            Calendar::weekly("UTC", "23:59:59.999".parse().unwrap(), &[Weekday::Thursday]).unwrap();
        let schedule = |n| {
            Schedule::calendar(
                JobId(format!("job-{n}")),
                "test".into(),
                serde_json::Value::Null,
                rule.clone(),
                0,
            )
            .unwrap()
        };
        plan.jobs = (0..DEFAULT_JOBS_PER_SCOPE).map(schedule).collect();
        // A full calendar plan fits this budget without formatting local times.
        assert!(binary::serialized_size(&plan, 8 * 1024).is_ok());
        plan.data_changes = (0..MAX_DATA_CHANGES)
            .map(|n| (format!("key-{n}"), DataChange::Remove))
            .collect();
        plan.validate().unwrap();
        assert_wire_cardinality(&plan, true);

        plan.jobs.push(schedule(DEFAULT_JOBS_PER_SCOPE));
        assert_wire_cardinality(&plan, false);
        plan.jobs.pop();
        plan.data_changes.insert("extra".into(), DataChange::Remove);
        assert_wire_cardinality(&plan, false);
        plan.data_changes.remove("extra");

        let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
        let mut metadata = Metadata::default();
        for revision in 1..=MAX_RECEIPTS as u64 {
            metadata
                .record_install(&Receipt {
                    id: OperationId(Uuid::from_u128(u128::from(revision))),
                    installed_revision: revision,
                    ..receipt.clone()
                })
                .unwrap();
        }
        assert_wire_cardinality(&metadata, true);
        assert!(binary::serialized_size(&metadata, 8 * 1024).is_ok());
        let overflow = Receipt {
            id: OperationId(Uuid::from_u128(MAX_RECEIPTS as u128 + 1)),
            installed_revision: MAX_RECEIPTS as u64 + 1,
            ..receipt
        };
        assert_eq!(
            metadata.record_install(&overflow),
            Err(StoreError::Capacity)
        );
        Arc::make_mut(metadata.incoming.as_mut().unwrap())
            .receipts
            .push(Installed {
                id: overflow.id,
                source_group: overflow.validate_identity().unwrap(),
                digest: overflow.digest,
                revision: overflow.installed_revision,
            });
        assert_wire_cardinality(&metadata, false);

        let mut metadata = Metadata {
            aborted: (1..=MAX_RECEIPTS)
                .map(|n| Aborted {
                    id: OperationId(Uuid::from_u128(n as u128)),
                    digest: [0; 32],
                })
                .collect(),
            ..Metadata::default()
        };
        assert_wire_cardinality(&metadata, true);
        assert!(binary::serialized_size(&metadata, 8 * 1024).is_ok());
        metadata.aborted.push(Aborted {
            id: overflow.id,
            digest: [0; 32],
        });
        assert_wire_cardinality(&metadata, false);
    }

    #[test]
    fn receipt_histories_reject_conflicting_roles_duplicate_revisions_and_noncanonical_keys() {
        let assert_corrupt = |metadata: Metadata| {
            let mut bytes = Vec::new();
            binary::append(&metadata, &mut bytes, MAX_BYTES).unwrap();
            assert!(matches!(
                binary::decode::<Metadata>(&bytes),
                Err(binary::Error::Invalid)
            ));
            let text = serde_json::to_vec(&metadata).unwrap();
            assert!(
                serde_json::from_slice::<Metadata>(&text)
                    .unwrap_err()
                    .to_string()
                    .contains("invalid chat handoff metadata")
            );
        };
        let plan = plan(None);
        let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
        let first = Installed {
            id: receipt.id,
            source_group: receipt.validate_identity().unwrap(),
            digest: receipt.digest,
            revision: receipt.installed_revision,
        };
        let later = Installed {
            id: OperationId(Uuid::from_u128(2)),
            revision: 2,
            ..first
        };
        for receipts in [
            vec![],
            vec![
                first,
                Installed {
                    revision: 2,
                    ..first
                },
            ],
            vec![later, first],
            vec![
                first,
                Installed {
                    revision: first.revision,
                    ..later
                },
            ],
            vec![Installed {
                source_group: 0,
                ..first
            }],
            vec![Installed {
                revision: 0,
                ..first
            }],
        ] {
            assert_corrupt(Metadata {
                incoming: Some(Arc::new(Incoming {
                    destination: plan.destination.clone(),
                    receipts,
                    latest_revision: later.revision,
                })),
                ..Metadata::default()
            });
        }
        let mut metadata = Metadata::default();
        metadata.record_install(&receipt).unwrap();
        assert!(matches!(
            metadata.record_install(&Receipt {
                id: later.id,
                ..receipt.clone()
            }),
            Err(StoreError::Invalid(_))
        ));

        let aborted = Aborted {
            id: first.id,
            digest: first.digest,
        };
        assert_corrupt(Metadata {
            aborted: vec![aborted.clone()],
            ..metadata.clone()
        });
        assert_corrupt(Metadata {
            outgoing: Some(Outgoing::pending(
                plan.into(),
                receipt.into(),
                Deadline::default(),
            )),
            ..metadata
        });
        let later_abort = Aborted {
            id: later.id,
            digest: later.digest,
        };
        for aborted in [
            vec![aborted.clone(), aborted.clone()],
            vec![later_abort, aborted],
        ] {
            assert_corrupt(Metadata {
                aborted,
                ..Metadata::default()
            });
        }
    }

    #[tokio::test]
    async fn receipt_lookup_preserves_source_local_ids_when_installing_out_of_order() {
        let store = Arc::new(MemoryStore::default());
        let journal = Journal::new(store.clone(), Config::default()).unwrap();
        let cancel = CancellationToken::new();
        let mut revision = None;
        let mut installed = Vec::new();
        for (group, id) in [(9, 8), (6, 8), (2, 1)] {
            let mut plan = plan(revision);
            plan.id = OperationId(Uuid::from_u128(id));
            for scope in [&mut plan.source, &mut plan.destination] {
                scope.owner = Some(crate::model::UserId(1));
                scope.viewport = "settings".into();
            }
            let Target::Chat { peer, .. } = &mut plan.source.target else {
                unreachable!()
            };
            *peer = Peer::Group(group);
            assert!(
                store
                    .compare_exchange(&plan.source, None, &Record::default(), None)
                    .await
                    .unwrap()
            );
            let receipt = journal.run(&plan, &cancel).await.unwrap();
            revision = Some(receipt.installed_revision);
            installed.push((plan, receipt));
        }
        let destination = store
            .load(&installed[0].0.destination)
            .await
            .unwrap()
            .unwrap();
        // Decode the stored ordering as a persistent backend would, then
        // prove all three receipts match their own routes and revisions.
        let mut bytes = Vec::new();
        binary::append(&destination.handoff, &mut bytes, MAX_BYTES).unwrap();
        let metadata: Metadata = binary::decode(&bytes).unwrap();
        let mut other = installed[0].0.destination.clone();
        other.owner = None;
        let foreign_record = Record {
            handoff: metadata.clone(),
            ..destination.clone()
        };
        assert!(matches!(
            store
                .compare_exchange(&other, None, &foreign_record, None)
                .await,
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            metadata.validate_record(&installed[0].0.destination, destination.state_revision - 1),
            Err(StoreError::Corrupt(_))
        ));
        for (plan, receipt) in installed {
            assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
            assert!(
                metadata
                    .incoming(&receipt, destination.state_revision)
                    .unwrap()
            );
        }
    }

    #[test]
    fn outgoing_plan_decoding_checks_digest_and_revision_room() {
        use crate::codec::binary;

        let mut boundary = plan(Some(u64::MAX - 1));
        boundary.source_revision = u64::MAX - 2;
        let digest = boundary.digest(MAX_BYTES).unwrap();
        let receipt = boundary.receipt(digest).unwrap();
        let good = Outgoing::pending(
            boundary.into(),
            receipt.into(),
            Deadline::from_millis(u128::MAX),
        );
        let mut wrong_digest = good.clone();
        Arc::make_mut(&mut wrong_digest.receipt).digest[0] ^= 1;
        let mut complete = good.clone();
        complete.pending = None;
        let mut wrong_revision = complete.clone();
        wrong_revision.source_revision += 1;
        let mut wrong_route = complete.clone();
        Arc::make_mut(&mut wrong_route.receipt).destination = good.receipt.source.clone();
        let mut truncated = serde_json::to_value(&complete).unwrap();
        truncated.as_object_mut().unwrap().remove("plan");
        assert!(serde_json::from_value::<Outgoing>(truncated).is_err());
        let mut truncated = serde_json::to_value(&good).unwrap();
        truncated["cooldown"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<Outgoing>(truncated).is_err());
        let mut bytes = Vec::new();
        for (outgoing, valid) in [
            (good.clone(), true),
            (complete, true),
            (wrong_digest, false),
            (wrong_revision, false),
            (wrong_route, false),
        ] {
            let text = serde_json::to_string(&outgoing).unwrap();
            bytes.clear();
            binary::append(&outgoing, &mut bytes, usize::MAX).unwrap();
            if valid {
                assert_eq!(serde_json::from_str::<Outgoing>(&text).unwrap(), outgoing);
                assert_eq!(binary::decode::<Outgoing>(&bytes).unwrap(), outgoing);
            } else {
                assert!(serde_json::from_str::<Outgoing>(&text).is_err());
                assert!(matches!(
                    binary::decode::<Outgoing>(&bytes),
                    Err(binary::Error::Invalid)
                ));
            }
        }

        for (source_revision, destination_revision) in [(u64::MAX - 1, None), (0, Some(u64::MAX))] {
            let mut exhausted = plan(destination_revision);
            exhausted.source_revision = source_revision;
            assert!(matches!(
                exhausted.validate(),
                Err(StoreError::Invalid(reason)) if reason == "chat handoff revision exhausted"
            ));
            let receipt = Receipt {
                installed_revision: exhausted.installed_revision().unwrap_or(1),
                digest: exhausted.digest(MAX_BYTES).unwrap(),
                ..good.receipt.as_ref().clone()
            };
            let outgoing = Outgoing::pending(exhausted.into(), receipt.into(), Deadline::default());
            let text = serde_json::to_string(&outgoing).unwrap();
            assert!(serde_json::from_str::<Outgoing>(&text).is_err());
            bytes.clear();
            binary::append(&outgoing, &mut bytes, usize::MAX).unwrap();
            assert!(matches!(
                binary::decode::<Outgoing>(&bytes),
                Err(binary::Error::Invalid)
            ));
        }
    }

    #[tokio::test]
    async fn handoff_admission_limit_counts_the_exact_messagepack_plan() {
        use sha2::{Digest, Sha256};

        let mut plan = plan(None);
        plan.data_changes.insert(
            "seed".into(),
            DataChange::Set(serde_json::Value::String("\0".repeat(4096))),
        );
        plan.jobs.push(Schedule::once(
            JobId("budget-job".into()),
            "job".into(),
            serde_json::json!({"zero": -0.0}),
            0,
        ));
        let mut bytes = Vec::new();
        let limit = binary::append(&plan, &mut bytes, MAX_BYTES).unwrap();
        let expected: [u8; 32] = Sha256::digest(&bytes).into();
        let store = Arc::new(MemoryStore::default());
        assert!(
            store
                .compare_exchange(&plan.source, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let journal = |max_plan_bytes| {
            Journal::new(
                store.clone(),
                Config {
                    max_plan_bytes,
                    ..Config::default()
                },
            )
            .unwrap()
        };
        let cancel = CancellationToken::new();
        let too_small = journal(limit - 1);
        assert!(matches!(
            too_small.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Capacity))
        ));
        assert!(
            too_small
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap()
                .is_none()
        );
        assert!(store.load(&plan.destination).await.unwrap().is_none());
        let receipt = journal(limit).run(&plan, &cancel).await.unwrap();
        assert_eq!(receipt.digest, expected);
        assert_eq!(too_small.run(&plan, &cancel).await.unwrap(), receipt);
    }

    #[cfg(feature = "archive")]
    #[tokio::test]
    async fn archive_replay_preserves_exact_handoff_intent_and_confirmation() {
        use crate::{scheduler::Calendar, store::archive};

        let source = Arc::new(MemoryStore::default());
        let mut plan = plan(None);
        let job = Schedule::calendar(
            JobId("scheduled".into()),
            "job".into(),
            serde_json::json!({"zero": -0.0}),
            Calendar::daily("America/New_York", "01:30:00.125".parse().unwrap()).unwrap(),
            0,
        )
        .unwrap();
        let job_id = job.id.clone();
        plan.jobs.push(job);
        let seed = serde_json::json!({"nested": [-0.0, "日本語"]});
        plan.data_changes
            .insert("seed".into(), DataChange::Set(seed.clone()));
        const SEED_BYTES: usize = 64 * 1024;
        plan.data_changes.insert(
            "large".into(),
            DataChange::Set("x".repeat(SEED_BYTES).into()),
        );
        let deep = (0..121).fold(serde_json::Value::Null, |value, _| {
            serde_json::Value::Array(vec![value])
        });
        plan.data_changes
            .insert("deep".into(), DataChange::Set(deep.clone()));
        let mut too_deep = plan.clone();
        too_deep.data_changes.insert(
            "deep".into(),
            DataChange::Set(serde_json::Value::Array(vec![deep])),
        );
        assert!(matches!(too_deep.validate(), Err(StoreError::Invalid(_))));
        let mut changed = plan.clone();
        changed.data_changes.insert(
            "seed".into(),
            DataChange::Set(serde_json::json!({"nested": [0.0, "日本語"]})),
        );
        assert_ne!(plan, changed);
        let mut changed_job = plan.clone();
        changed_job.jobs[0].payload = serde_json::json!({"zero": 0.0}).into();
        assert!(
            source
                .compare_exchange(&plan.source, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let cancel = CancellationToken::new();
        let gated = Arc::new(GatedStore {
            inner: source.clone(),
            scope: plan.destination.clone(),
            write: std::sync::Mutex::new(Some(GatedWrite::Reject(StoreError::Unavailable(
                "pause after source freeze".into(),
            )))),
            read_gate: Default::default(),
            dispatched: Notify::new(),
            resume: Notify::new(),
        });
        let journal = Journal::new(gated, Config::default()).unwrap();
        assert!(matches!(
            journal.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Unavailable(_)))
        ));
        let frozen = source.load(&plan.source).await.unwrap().unwrap();
        let frozen_bytes = binary::serialized_size(&frozen.handoff, MAX_BYTES).unwrap();
        let config = archive::Config::default();
        let mut bytes = Vec::new();
        archive::export(source.as_ref(), &mut bytes, &config, &cancel)
            .await
            .unwrap();
        let mut prepared = archive::prepare(bytes.as_slice(), &config, &cancel)
            .await
            .unwrap();
        let occupied = Arc::new(MemoryStore::default());
        assert_eq!(
            prepared
                .apply(occupied.as_ref(), &cancel)
                .await
                .unwrap()
                .inserted,
            1
        );
        let resumed = Journal::new(occupied.clone(), Config::default()).unwrap();
        assert!(matches!(
            resumed.inspect(&plan.source, plan.id, &cancel).await.unwrap(),
            Some(Status::Frozen(frozen)) if frozen.as_ref() == &plan
        ));
        assert!(matches!(
            resumed.run(&changed_job, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));
        let receipt = journal.run(&plan, &cancel).await.unwrap();
        assert_eq!(
            journal
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap(),
            Some(Status::Complete(Arc::new(receipt.clone())))
        );
        let retired = source.load(&plan.source).await.unwrap().unwrap();
        let retired_bytes = binary::serialized_size(&retired.handoff, MAX_BYTES).unwrap();
        assert!(retired_bytes + SEED_BYTES <= frozen_bytes);
        assert!(matches!(
            journal.run(&changed, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));

        bytes.clear();
        archive::export(source.as_ref(), &mut bytes, &config, &cancel)
            .await
            .unwrap();
        let mut prepared = archive::prepare(bytes.as_slice(), &config, &cancel)
            .await
            .unwrap();
        let restored = Arc::new(MemoryStore::default());
        let initial = prepared.apply(restored.as_ref(), &cancel).await.unwrap();
        assert_eq!(initial.inserted, 2);
        let replay = prepared.apply(restored.as_ref(), &cancel).await.unwrap();
        assert_eq!(replay.already_present, 2);
        let destination = restored.load(&plan.destination).await.unwrap().unwrap();
        assert!(json_values_equal(&destination.state.data["seed"], &seed));
        assert_eq!(destination.inbox.jobs[&job_id].schedule, plan.jobs[0]);

        let reloaded = Journal::new(restored, Config::default()).unwrap();
        assert_eq!(reloaded.run(&plan, &cancel).await.unwrap(), receipt);
        assert!(matches!(
            reloaded.run(&changed, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));
        assert!(matches!(
            reloaded.run(&changed_job, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));
        assert!(matches!(
            prepared.apply(occupied.as_ref(), &cancel).await,
            Err(archive::Error::Conflict { scope }) if *scope == plan.source
        ));
        assert!(occupied.load(&plan.destination).await.unwrap().is_none());
        assert_eq!(resumed.run(&plan, &cancel).await.unwrap(), receipt);
    }

    fn queued_input(scope: &Scope, id: &str) -> Envelope {
        Envelope {
            id: EventId(id.into()),
            scope: scope.clone(),
            actor: None,
            actor_language_code: None,
            received_at_ms: 0,
            event: Event::Internal {
                name: id.into(),
                payload: serde_json::Value::Null.into(),
            },
            message_metadata: None,
            raw: None,
        }
    }

    #[tokio::test]
    async fn retired_maintenance_requires_the_exact_handoff_and_reviewed_head() {
        use crate::scheduler::{Scheduler, Status};

        async fn check(store: Arc<dyn Store>) {
            let plan = plan(None);
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            assert!(matches!(
                inbox.inspect_retired(&plan.source, plan.id).await,
                Err(StoreError::Conflict)
            ));
            let mut source = Record::default();
            source
                .state
                .data
                .insert("keep".into(), serde_json::json!(true));
            assert!(
                store
                    .compare_exchange(&plan.source, None, &source, None)
                    .await
                    .unwrap()
            );
            inbox
                .ingest(queued_input(&plan.source, "first"))
                .await
                .unwrap();
            inbox
                .ingest(queued_input(&plan.source, "second"))
                .await
                .unwrap();
            let scheduler = Scheduler::new(inbox.clone(), Limits::default()).unwrap();
            let job = JobId("retained".into());
            scheduler
                .schedule(
                    &plan.source,
                    Schedule::once(job.clone(), "retained".into(), serde_json::Value::Null, 0),
                )
                .await
                .unwrap();
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let handoff = journal.run(&plan, &CancellationToken::new()).await.unwrap();
            assert_eq!(
                scheduler.status(&plan.source, &job).await.unwrap(),
                Some(Status::HandoffFrozen)
            );
            assert!(
                inbox
                    .claim(&plan.source, Duration::from_secs(1))
                    .await
                    .unwrap()
                    .is_none()
            );

            let snapshot = inbox.inspect_retired(&plan.source, plan.id).await.unwrap();
            assert_eq!(snapshot.handoff, handoff);
            let first = snapshot.inbox.queue.front().unwrap();
            let (sequence, id) = (first.sequence, &first.envelope.id);
            let wrong = OperationId(Uuid::from_u128(2));
            assert_eq!(
                inbox
                    .discard_retired(&plan.source, wrong, sequence, id)
                    .await,
                Err(StoreError::Conflict)
            );
            assert_eq!(
                scheduler
                    .cancel_retired(&plan.source, wrong, job.clone())
                    .await,
                Err(StoreError::Conflict)
            );
            scheduler
                .cancel_retired(&plan.source, plan.id, job.clone())
                .await
                .unwrap();
            assert_eq!(
                scheduler.status(&plan.source, &job).await.unwrap(),
                Some(Status::Cancelled)
            );

            let (a, b) = tokio::join!(
                inbox.discard_retired(&plan.source, plan.id, sequence, id),
                inbox.discard_retired(&plan.source, plan.id, sequence, id),
            );
            assert!(matches!(
                (a, b),
                (Ok(()), Err(StoreError::Conflict)) | (Err(StoreError::Conflict), Ok(()))
            ));
            let latest = inbox.inspect_retired(&plan.source, plan.id).await.unwrap();
            assert_eq!(latest.handoff, handoff);
            assert_eq!(latest.inbox.queue.front().unwrap().envelope.id.0, "second");
            assert_eq!(
                latest.inbox.receipts.back().unwrap().outcome,
                crate::inbox::ReceiptOutcome::Discarded
            );
            assert_eq!(
                store
                    .load_state(&plan.source)
                    .await
                    .unwrap()
                    .unwrap()
                    .state
                    .data["keep"],
                serde_json::json!(true)
            );
        }

        check(Arc::new(MemoryStore::default())).await;
        #[cfg(feature = "redb")]
        {
            let dir = tempfile::tempdir().unwrap();
            check(Arc::new(
                crate::store::RedbStore::open(dir.path().join("store")).unwrap(),
            ))
            .await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn handoff_waits_for_render_authority_and_replay_keeps_destination_edits() {
        let store = Arc::new(MemoryStore::default());
        let repo = Repository::new(store.clone());
        let journal = Journal::new(store, Config::default()).unwrap();
        let mut plan = plan(Some(0));
        plan.data_changes.insert(
            "seed".into(),
            DataChange::Set(serde_json::json!("migrated")),
        );
        let cancel = CancellationToken::new();
        let owner = Uuid::from_u128(2);
        let ttl = Duration::from_secs(60);
        let source = repo.claim(&plan.source, owner, ttl).await.unwrap();
        let destination = repo.claim(&plan.destination, owner, ttl).await.unwrap();

        for (scope, token) in [(&plan.source, source), (&plan.destination, destination)] {
            let expiry = repo
                .backend()
                .load_control(scope)
                .await
                .unwrap()
                .unwrap()
                .lease
                .unwrap()
                .expires_at_ms;
            assert!(matches!(
                journal.run(&plan, &cancel).await,
                Err(Error::Store(StoreError::Busy { until_ms })) if until_ms == expiry
            ));
            assert_eq!(
                journal
                    .inspect(&plan.source, plan.id, &cancel)
                    .await
                    .unwrap(),
                None,
            );
            repo.release(scope, token).await.unwrap();
        }

        let receipt = journal.run(&plan, &cancel).await.unwrap();
        assert_eq!(receipt.installed_revision, 1);
        assert!(matches!(
            repo.claim(&plan.source, owner, ttl).await,
            Err(StoreError::ScopeHandoff)
        ));

        let mut claimed = repo
            .claim_with_state(&plan.destination, owner, ttl)
            .await
            .unwrap();
        assert_eq!(claimed.revision, receipt.installed_revision);
        assert_eq!(claimed.state.data["seed"], serde_json::json!("migrated"));
        claimed
            .state
            .data
            .insert("seed".into(), serde_json::json!("edited"));
        let (revision, _) = repo
            .save(
                &plan.destination,
                claimed.token,
                claimed.revision,
                claimed.state,
            )
            .await
            .unwrap();

        // A completed replay is still a read while the destination is leased.
        assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
        repo.release(&plan.destination, claimed.token)
            .await
            .unwrap();
        let destination = repo
            .backend()
            .load_state(&plan.destination)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(destination.control.state_revision, revision);
        assert_eq!(destination.state.data["seed"], serde_json::json!("edited"));
    }

    #[tokio::test]
    async fn record_writes_preserve_handoff_receipts_and_retirement() {
        async fn check(store: Arc<dyn Store>) {
            let plan = plan(None);
            assert!(
                store
                    .compare_exchange(&plan.source, None, &Record::default(), None)
                    .await
                    .unwrap()
            );
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let receipt = journal.run(&plan, &CancellationToken::new()).await.unwrap();
            let retired = store.load(&plan.source).await.unwrap().unwrap();
            let reopened = Record {
                version: retired.version + 1,
                handoff: Metadata::default(),
                ..retired.clone()
            };
            assert_eq!(
                store
                    .compare_exchange(&plan.source, Some(retired.control()), &reopened, None)
                    .await,
                Err(StoreError::ScopeHandoff)
            );
            assert_eq!(
                store.load_control(&plan.source).await.unwrap(),
                Some(retired.control())
            );
            let loaded = store.load(&plan.destination).await.unwrap().unwrap();
            let expected = loaded.control();
            let mut next = StateRow {
                control: expected,
                state: loaded.state,
            };
            next.control.version += 1;
            next.control.state_revision += 1;
            next.state
                .data
                .insert("saved".into(), serde_json::json!(true));
            let schedule = Schedule::once(
                JobId("next".into()),
                "next".into(),
                serde_json::Value::Null,
                5,
            );
            let mut inbox = loaded.inbox;
            inbox
                .jobs
                .insert(schedule.id.clone(), Job::scheduled(&schedule));
            assert!(
                store
                    .compare_exchange_state(&plan.destination, expected, &next, Some(&inbox), None)
                    .await
                    .unwrap()
            );
            assert!(
                store
                    .scan_ready(None, 4, 2)
                    .await
                    .unwrap()
                    .into_parts()
                    .0
                    .is_empty()
            );
            next.state.data.clear();
            inbox.jobs.clear();
            assert!(
                !store
                    .compare_exchange_state(&plan.destination, expected, &next, Some(&inbox), None)
                    .await
                    .unwrap()
            );
            let stored = store.load(&plan.destination).await.unwrap().unwrap();
            assert_eq!(stored.version, expected.version + 1);
            assert_eq!(stored.state.data["saved"], serde_json::json!(true));
            assert!(stored.inbox.jobs.contains_key(&schedule.id));
            assert!(
                stored
                    .handoff
                    .incoming(&receipt, stored.state_revision)
                    .unwrap()
            );
            assert_eq!(
                store.scan_ready(None, 5, 2).await.unwrap().into_parts().0,
                std::slice::from_ref(&plan.destination)
            );

            let current = stored.control();
            let mut save = Record {
                version: current.version + 1,
                handoff: Metadata::default(),
                ..stored
            };
            save.state.data.insert("updated".into(), 42.into());
            assert!(matches!(
                store
                    .compare_exchange(&plan.destination, Some(current), &save, None)
                    .await,
                Err(StoreError::Invalid(_))
            ));
            let unchanged = store.load(&plan.destination).await.unwrap().unwrap();
            assert_eq!(unchanged.control(), current);
            assert!(!unchanged.state.data.contains_key("updated"));

            save.handoff = unchanged.handoff;
            assert!(
                store
                    .compare_exchange(&plan.destination, Some(current), &save, None)
                    .await
                    .unwrap()
            );
            save.handoff = Metadata::default();
            assert!(
                !store
                    .compare_exchange(&plan.destination, Some(current), &save, None)
                    .await
                    .unwrap()
            );

            let saved = store.load(&plan.destination).await.unwrap().unwrap();
            assert_eq!(saved.state.data["updated"], 42);
            assert!(
                saved
                    .handoff
                    .incoming(&receipt, saved.state_revision)
                    .unwrap()
            );
            assert_eq!(
                store.scan_ready(None, 5, 2).await.unwrap().into_parts().0,
                std::slice::from_ref(&plan.destination)
            );
        }

        check(Arc::new(MemoryStore::default())).await;
        #[cfg(feature = "redb")]
        {
            let dir = tempfile::tempdir().unwrap();
            check(Arc::new(
                crate::store::RedbStore::open(dir.path().join("store")).unwrap(),
            ))
            .await;
        }
    }

    #[tokio::test]
    async fn dedicated_handoff_cas_requires_matching_metadata_and_preserves_history() {
        async fn check(store: Arc<dyn Store>) {
            let mut first = plan(None);
            first.id = OperationId(Uuid::from_u128(8));
            let mut second = plan(Some(1));
            second.id = OperationId(Uuid::from_u128(4));
            let receipt = |plan: &Plan| plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
            let first_receipt = receipt(&first);
            let second_receipt = receipt(&second);
            let mut initial = Record::default();
            initial.handoff.aborted.push(Aborted {
                id: OperationId(Uuid::from_u128(2)),
                digest: [2; 32],
            });
            assert!(
                store
                    .compare_exchange(&first.source, None, &initial, None)
                    .await
                    .unwrap()
            );
            let active = store.load_handoff(&first.source).await.unwrap().unwrap();
            let pending = |plan: &Plan, receipt: &Receipt| Metadata {
                outgoing: Some(Outgoing::pending(
                    plan.clone().into(),
                    receipt.clone().into(),
                    Deadline::default(),
                )),
                ..active.handoff.clone()
            };
            let mut rewritten = pending(&first, &first_receipt);
            rewritten.aborted.clear();
            assert!(matches!(
                store
                    .compare_exchange_handoff(&first.source, &active, rewritten, None)
                    .await,
                Err(StoreError::Invalid(_))
            ));
            let frozen = store
                .compare_exchange_handoff(
                    &first.source,
                    &active,
                    pending(&first, &first_receipt),
                    None,
                )
                .await
                .unwrap()
                .unwrap();
            let row = store.load_handoff(&first.source).await.unwrap().unwrap();
            let witness = HandoffRow {
                control: frozen,
                handoff: pending(&second, &second_receipt),
            };
            let mut confirmed = witness.handoff.clone();
            confirmed.outgoing.as_mut().unwrap().pending = None;
            assert!(matches!(
                store
                    .compare_exchange_handoff(&first.source, &witness, confirmed.clone(), None)
                    .await,
                Err(StoreError::Corrupt(_))
            ));
            assert!(matches!(
                store
                    .compare_exchange_handoff(&first.source, &row, confirmed, None)
                    .await,
                Err(StoreError::Invalid(_))
            ));
            assert!(matches!(
                store
                    .compare_exchange_handoff(&first.source, &row, active.handoff.clone(), None)
                    .await,
                Err(StoreError::Invalid(_))
            ));
            Journal::new(store.clone(), Config::default())
                .unwrap()
                .abort(&first.source, first.id, &CancellationToken::new())
                .await
                .unwrap();
            let aborted = store.load_handoff(&first.source).await.unwrap().unwrap();
            assert_eq!(aborted.handoff.aborted.len(), 2);
            assert_eq!(
                aborted.handoff.aborted(first.id).unwrap().digest,
                first_receipt.digest
            );

            let mut destination = Record {
                state_revision: 1,
                ..Record::default()
            };
            destination.handoff.record_install(&first_receipt).unwrap();
            assert!(
                store
                    .compare_exchange(&first.destination, None, &destination, None)
                    .await
                    .unwrap()
            );
            let row = store
                .load_handoff(&first.destination)
                .await
                .unwrap()
                .unwrap();
            let mut rewritten = Metadata::default();
            rewritten.record_install(&second_receipt).unwrap();
            assert!(matches!(
                store
                    .compare_exchange_handoff_install(
                        &first.destination,
                        &row,
                        State::default(),
                        None,
                        rewritten.clone(),
                        None
                    )
                    .await,
                Err(StoreError::Invalid(_))
            ));
            let witness = HandoffRow {
                control: row.control,
                handoff: Metadata::default(),
            };
            assert!(matches!(
                store
                    .compare_exchange_handoff_install(
                        &first.destination,
                        &witness,
                        State::default(),
                        None,
                        rewritten.clone(),
                        None
                    )
                    .await,
                Err(StoreError::Corrupt(_))
            ));
            let mut appended = row.handoff.clone();
            appended.record_install(&second_receipt).unwrap();
            assert!(
                store
                    .compare_exchange_handoff_install(
                        &first.destination,
                        &row,
                        State::default(),
                        None,
                        appended,
                        None
                    )
                    .await
                    .unwrap()
            );
            assert!(
                !store
                    .compare_exchange_handoff_install(
                        &first.destination,
                        &witness,
                        State::default(),
                        None,
                        rewritten,
                        None
                    )
                    .await
                    .unwrap()
            );
            let saved = store
                .load_handoff(&first.destination)
                .await
                .unwrap()
                .unwrap();
            for receipt in [&first_receipt, &second_receipt] {
                assert!(
                    saved
                        .handoff
                        .incoming(receipt, saved.control.state_revision)
                        .unwrap()
                );
            }
        }

        check(Arc::new(MemoryStore::default())).await;
        #[cfg(feature = "redb")]
        {
            let dir = tempfile::tempdir().unwrap();
            check(Arc::new(
                crate::store::RedbStore::open(dir.path().join("store")).unwrap(),
            ))
            .await;
        }
    }

    enum GatedWrite {
        Pause,
        Reject(StoreError),
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ReadGate {
        FullRecord,
        HandoffAfterFirst,
        HandoffDestination,
        Handoff,
        PauseDestinationAfterSnapshot,
    }

    struct GatedStore {
        inner: Arc<MemoryStore>,
        scope: Scope,
        write: std::sync::Mutex<Option<GatedWrite>>,
        read_gate: std::sync::Mutex<Option<ReadGate>>,
        dispatched: Notify,
        resume: Notify,
    }

    impl GatedStore {
        fn check_read(&self, scope: &Scope, kind: ReadGate) -> Result<(), StoreError> {
            if *scope == self.scope {
                let mut gate = self.read_gate.lock().unwrap();
                if *gate == Some(kind) {
                    return Err(StoreError::Unavailable(
                        "requested projection unavailable".into(),
                    ));
                }
                if *gate == Some(ReadGate::HandoffAfterFirst) && kind == ReadGate::Handoff {
                    *gate = Some(ReadGate::Handoff);
                }
            }
            Ok(())
        }

        async fn gate_write(&self, scope: &Scope) -> Result<(), StoreError> {
            if *scope == self.scope {
                let write = self.write.lock().unwrap().take();
                match write {
                    Some(GatedWrite::Pause) => {
                        self.dispatched.notify_one();
                        self.resume.notified().await;
                    }
                    Some(GatedWrite::Reject(error)) => return Err(error),
                    None => {}
                }
            }
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl Store for GatedStore {
        async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
            self.check_read(scope, ReadGate::FullRecord)?;
            self.inner.load(scope).await
        }

        async fn load_if_changed(
            &self,
            scope: &Scope,
            known: Option<u64>,
        ) -> Result<RecordUpdate, StoreError> {
            self.inner.load_if_changed(scope, known).await
        }
        async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
            self.inner.load_batch(scopes).await
        }
        async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
            self.inner.load_control(scope).await
        }
        async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError> {
            self.check_read(scope, ReadGate::Handoff)?;
            self.inner.load_handoff(scope).await
        }
        async fn load_handoff_destination(
            &self,
            scope: &Scope,
            revision: Option<u64>,
            additional_jobs: usize,
            now_ms: u64,
        ) -> Result<Option<HandoffDestinationRow>, StoreError> {
            self.check_read(scope, ReadGate::HandoffDestination)?;
            let result = self
                .inner
                .load_handoff_destination(scope, revision, additional_jobs, now_ms)
                .await?;
            let pause = if *scope == self.scope {
                let mut gate = self.read_gate.lock().unwrap();
                if *gate == Some(ReadGate::PauseDestinationAfterSnapshot) {
                    *gate = None;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if pause {
                self.dispatched.notify_one();
                self.resume.notified().await;
            }
            Ok(result)
        }
        async fn compare_exchange_handoff_install(
            &self,
            scope: &Scope,
            expected: &HandoffRow,
            state: State,
            inbox: Option<Partition>,
            handoff: Metadata,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            self.gate_write(scope).await?;
            self.inner
                .compare_exchange_handoff_install(scope, expected, state, inbox, handoff, deadline)
                .await
        }
        async fn compare_exchange_handoff(
            &self,
            scope: &Scope,
            expected: &HandoffRow,
            handoff: Metadata,
            deadline: Option<WriteDeadline>,
        ) -> Result<Option<RecordControl>, StoreError> {
            self.gate_write(scope).await?;
            self.inner
                .compare_exchange_handoff(scope, expected, handoff, deadline)
                .await
        }
        async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
            self.inner.load_state(scope).await
        }
        async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
            self.inner.load_states(scopes).await
        }
        async fn load_inboxes(
            &self,
            scopes: &[Scope],
        ) -> Result<Vec<Option<InboxRow>>, StoreError> {
            self.inner.load_inboxes(scopes).await
        }
        async fn load_inbox_head(
            &self,
            scope: &Scope,
            now_ms: u64,
            max_attempts: Option<u32>,
            budget: crate::store::StorageBudget,
        ) -> Result<Option<crate::store::InboxHeadRow>, StoreError> {
            self.inner
                .load_inbox_head(scope, now_ms, max_attempts, budget)
                .await
        }
        async fn load_retired_inbox(
            &self,
            scope: &Scope,
            handoff: OperationId,
        ) -> Result<(InboxRow, Receipt), StoreError> {
            self.inner.load_retired_inbox(scope, handoff).await
        }
        async fn compare_exchange_lease(
            &self,
            scope: &Scope,
            expected: RecordControl,
            next: RecordControl,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            self.inner
                .compare_exchange_lease(scope, expected, next, deadline)
                .await
        }
        async fn compare_exchange_state(
            &self,
            scope: &Scope,
            expected: RecordControl,
            next: &StateRow,
            inbox: Option<&crate::inbox::Partition>,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            self.inner
                .compare_exchange_state(scope, expected, next, inbox, deadline)
                .await
        }
        async fn compare_exchange_inbox(
            &self,
            scope: &Scope,
            expected: RecordControl,
            inbox: &Partition,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            self.inner
                .compare_exchange_inbox(scope, expected, inbox, deadline)
                .await
        }
        async fn compare_exchange(
            &self,
            scope: &Scope,
            expected: Option<RecordControl>,
            next: &Record,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            self.gate_write(scope).await?;
            self.inner
                .compare_exchange(scope, expected, next, deadline)
                .await
        }
        async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
            self.inner.scan(after, limit).await
        }
        async fn scan_ready(
            &self,
            after: Option<&ReadyCursor>,
            now_ms: u64,
            limit: usize,
        ) -> Result<ReadyPage, StoreError> {
            self.inner.scan_ready(after, now_ms, limit).await
        }
    }

    #[tokio::test]
    async fn confirmation_uses_the_freeze_snapshot_without_reading_the_source_again() {
        for resumed in [false, true] {
            let plan = plan(None);
            let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
            let cancel = CancellationToken::new();
            let store = Arc::new(GatedStore {
                inner: Arc::new(MemoryStore::default()),
                scope: plan.source.clone(),
                write: Default::default(),
                read_gate: std::sync::Mutex::new(Some(ReadGate::HandoffAfterFirst)),
                dispatched: Notify::new(),
                resume: Notify::new(),
            });
            let mut source = Record::default();
            if resumed {
                source.state_revision = 1;
                source.handoff.outgoing = Some(Outgoing::pending(
                    plan.clone().into(),
                    receipt.clone().into(),
                    Deadline::default(),
                ));
            }
            assert!(
                store
                    .inner
                    .compare_exchange(&plan.source, None, &source, None)
                    .await
                    .unwrap()
            );
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
            let retired = store
                .inner
                .load_handoff(&plan.source)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retired.control.version, if resumed { 1 } else { 2 });
            assert!(!retired.control.handoff_pending);
            assert_eq!(
                retired
                    .handoff
                    .completed_receipt(&plan.source, plan.id, 1)
                    .unwrap(),
                receipt
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn install_retry_uses_concurrent_receipt_and_refreshes_the_stale_source_snapshot() {
        let plan = plan(None);
        let cancel = CancellationToken::new();
        let store = Arc::new(GatedStore {
            inner: Arc::new(MemoryStore::default()),
            scope: plan.destination.clone(),
            write: std::sync::Mutex::new(Some(GatedWrite::Pause)),
            read_gate: Default::default(),
            dispatched: Notify::new(),
            resume: Notify::new(),
        });
        assert!(
            store
                .inner
                .compare_exchange(&plan.source, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let journal = Journal::new(store.clone(), Config::default()).unwrap();
        let run = journal.run(&plan, &cancel);
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => panic!("handoff returned before attempting install: {result:?}"),
            () = store.dispatched.notified() => {}
        }
        let inbox = Inbox::new(store.inner.clone(), Default::default()).unwrap();
        let late = queued_input(&plan.source, "after-freeze");
        inbox.ingest(late.clone()).await.unwrap();
        let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
        let mut installed = Record {
            state_revision: receipt.installed_revision,
            fence: 1,
            inbox: Partition {
                fence: 1,
                ..Partition::default()
            },
            ..Record::default()
        };
        installed.handoff.record_install(&receipt).unwrap();
        assert!(
            store
                .inner
                .compare_exchange(&plan.destination, None, &installed, None)
                .await
                .unwrap()
        );
        *store.read_gate.lock().unwrap() = Some(ReadGate::Handoff);
        store.resume.notify_one();

        assert_eq!(run.await.unwrap(), receipt);
        assert_eq!(
            store.load_control(&plan.destination).await.unwrap(),
            Some(installed.control())
        );
        let source = store.inner.load(&plan.source).await.unwrap().unwrap();
        assert_eq!(source.version, 3);
        assert_eq!(*source.inbox.queue[0].envelope, late);
        assert_eq!(
            source
                .handoff
                .completed_receipt(&plan.source, plan.id, source.state_revision)
                .unwrap(),
            receipt
        );
    }

    #[tokio::test(start_paused = true)]
    async fn handoff_refreshes_a_destination_read_delayed_past_lease_expiry() {
        let plan = plan(Some(0));
        let store = Arc::new(GatedStore {
            inner: Arc::new(MemoryStore::default()),
            scope: plan.destination.clone(),
            write: Default::default(),
            read_gate: Default::default(),
            dispatched: Notify::new(),
            resume: Notify::new(),
        });
        let journal = Journal::new(store.clone(), Config::default()).unwrap();
        let cancel = CancellationToken::new();
        let until_ms = journal.clock.now() + 100;
        let destination = Record {
            fence: 1,
            lease: Some(Lease {
                token: LeaseToken {
                    owner: Uuid::from_u128(1),
                    fence: 1,
                },
                expires_at_ms: until_ms,
            }),
            ..Record::default()
        };
        for (scope, record) in [
            (&plan.source, &Record::default()),
            (&plan.destination, &destination),
        ] {
            assert!(
                store
                    .inner
                    .compare_exchange(scope, None, record, None)
                    .await
                    .unwrap()
            );
        }
        assert!(matches!(
            journal.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Busy { until_ms: expiry })) if expiry == until_ms
        ));
        assert!(
            journal
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap()
                .is_none()
        );

        *store.read_gate.lock().unwrap() = Some(ReadGate::PauseDestinationAfterSnapshot);
        let run = journal.run(&plan, &cancel);
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => panic!("preflight finished before the read gate: {result:?}"),
            () = store.dispatched.notified() => {}
        }
        tokio::time::advance(Duration::from_millis(200)).await;
        store.resume.notify_one();
        let receipt = run.await.unwrap();
        let installed = store
            .load_control(&plan.destination)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(installed.state_revision, receipt.installed_revision);
        assert!(installed.lease.is_none());
        assert_eq!(installed.fence, destination.fence + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn destination_install_keeps_an_admission_that_races_the_write() {
        for add_job in [false, true] {
            let mut plan = plan(Some(0));
            let job = JobId("installed".into());
            if add_job {
                plan.jobs.push(Schedule::once(
                    job.clone(),
                    "installed".into(),
                    serde_json::Value::Null,
                    Clock::new().now() + 60_000,
                ));
            }
            plan.data_changes
                .insert("removed".into(), DataChange::Remove);
            plan.data_changes
                .insert("already-absent".into(), DataChange::Remove);
            plan.data_changes
                .insert("unchanged".into(), DataChange::Set(7.into()));
            let store = Arc::new(GatedStore {
                inner: Arc::new(MemoryStore::default()),
                scope: plan.destination.clone(),
                write: std::sync::Mutex::new(Some(GatedWrite::Pause)),
                read_gate: std::sync::Mutex::new(Some(ReadGate::FullRecord)),
                dispatched: Notify::new(),
                resume: Notify::new(),
            });
            for scope in [&plan.source, &plan.destination] {
                let mut initial = Record::default();
                if scope == &plan.destination {
                    initial.state.data.insert("removed".into(), 1.into());
                    initial.state.data.insert("unchanged".into(), 7.into());
                }
                assert!(
                    store
                        .inner
                        .compare_exchange(scope, None, &initial, None)
                        .await
                        .unwrap()
                );
            }
            let cancel = CancellationToken::new();
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let run = journal.run(&plan, &cancel);
            tokio::pin!(run);
            tokio::select! {
                result = &mut run => panic!("handoff returned before install: {result:?}"),
                () = store.dispatched.notified() => {}
            }
            let late = queued_input(&plan.destination, "late");
            Inbox::new(store.inner.clone(), Default::default())
                .unwrap()
                .ingest(late.clone())
                .await
                .unwrap();
            let admitted = store
                .load_control(&plan.destination)
                .await
                .unwrap()
                .unwrap();
            store.resume.notify_one();
            let receipt = run.await.unwrap();
            let installed = store.inner.load(&plan.destination).await.unwrap().unwrap();
            assert_eq!(installed.state_revision, admitted.state_revision + 1);
            assert_eq!(installed.version, admitted.version + 1);
            assert_eq!(installed.fence, admitted.fence + 1);
            assert_eq!(installed.inbox.fence, admitted.inbox.fence + 1);
            assert_eq!(*installed.inbox.queue[0].envelope, late);
            assert_eq!(installed.inbox.jobs.contains_key(&job), add_job);
            assert_eq!(installed.state.generation, 1);
            assert_eq!(
                installed.state.data,
                BTreeMap::from([("unchanged".into(), 7.into())])
            );
            assert!(
                installed
                    .handoff
                    .incoming(&receipt, installed.state_revision)
                    .unwrap()
            );
            assert_eq!(
                store
                    .scan_ready(None, u64::MAX, 4)
                    .await
                    .unwrap()
                    .into_parts()
                    .0,
                std::slice::from_ref(&plan.destination)
            );
        }
    }

    #[tokio::test]
    async fn handoff_capacity_rejection_does_not_freeze_the_source_or_block_jobless_install() {
        let store = Arc::new(MemoryStore::default());
        let cancel = CancellationToken::new();
        let mut plan = plan(Some(0));
        plan.jobs.push(Schedule::once(
            JobId("new-job".into()),
            "run".into(),
            serde_json::Value::Null,
            0,
        ));
        let mut destination = Record::default();
        for i in 0..=DEFAULT_JOBS_PER_SCOPE {
            let schedule = Schedule::once(
                JobId(format!("retained-{i}")),
                "run".into(),
                serde_json::Value::Null,
                0,
            );
            destination
                .inbox
                .jobs
                .insert(schedule.id.clone(), Job::scheduled(&schedule));
        }
        for (scope, record) in [
            (&plan.source, &Record::default()),
            (&plan.destination, &destination),
        ] {
            assert!(
                store
                    .compare_exchange(scope, None, record, None)
                    .await
                    .unwrap()
            );
        }
        let journal = Journal::new(store.clone(), Config::default()).unwrap();
        assert!(matches!(
            journal.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Capacity))
        ));
        assert!(
            journal
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store.load_control(&plan.destination).await.unwrap(),
            Some(destination.control())
        );

        plan.id = OperationId(Uuid::from_u128(2));
        plan.jobs.clear();
        let receipt = journal.run(&plan, &cancel).await.unwrap();
        let installed = store.load(&plan.destination).await.unwrap().unwrap();
        assert_eq!(installed.state_revision, receipt.installed_revision);
        assert_eq!(installed.inbox.jobs, destination.inbox.jobs);
    }

    #[tokio::test]
    async fn unsorted_handoff_jobs_reject_duplicate_ids_and_only_match_the_retained_token() {
        let mut plan = plan(Some(0));
        let retained_id = JobId("middle".into());
        let schedule = |id, token| {
            Schedule::once_with_token(
                id,
                Uuid::from_u128(token),
                "job".into(),
                serde_json::Value::Null,
                0,
            )
        };
        let retained = schedule(retained_id.clone(), 2);
        plan.jobs = vec![
            schedule(JobId("z".into()), 1),
            retained.clone(),
            schedule(JobId("a".into()), 3),
            schedule(JobId("c".into()), 4),
            schedule(retained_id.clone(), 5),
        ];
        assert!(matches!(
            plan.validate(),
            Err(StoreError::Invalid(message)) if message == "duplicate handoff job ID"
        ));
        plan.jobs.pop();

        let mut destination = Record::default();
        destination
            .inbox
            .jobs
            .insert(retained_id.clone(), Job::scheduled(&retained));
        assert_eq!(
            crate::scheduler::maintain(
                &mut destination.inbox,
                &plan.destination,
                1,
                1,
                1,
                usize::MAX
            ),
            (true, 1)
        );
        destination.inbox.jobs.remove(&retained_id);
        let occurrence = destination.inbox.queue[0].envelope.clone();
        let store = Arc::new(MemoryStore::default());
        for (scope, record) in [
            (&plan.source, &Record::default()),
            (&plan.destination, &destination),
        ] {
            assert!(
                store
                    .compare_exchange(scope, None, record, None)
                    .await
                    .unwrap()
            );
        }
        let journal = Journal::new(store.clone(), Config::default()).unwrap();
        let cancel = CancellationToken::new();
        let single = Plan {
            jobs: vec![retained.clone()],
            ..plan.clone()
        };
        assert!(matches!(
            journal.run(&single, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));
        assert!(matches!(
            journal.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));
        assert!(
            journal
                .inspect(&plan.source, plan.id, &cancel)
                .await
                .unwrap()
                .is_none()
        );

        let replacement = schedule(retained_id.clone(), 5);
        plan.jobs[1] = replacement.clone();
        let interrupted = Journal::new(
            Arc::new(GatedStore {
                inner: store.clone(),
                scope: plan.destination.clone(),
                write: std::sync::Mutex::new(Some(GatedWrite::Reject(StoreError::Unavailable(
                    "install interrupted after freeze".into(),
                )))),
                read_gate: Default::default(),
                dispatched: Notify::new(),
                resume: Notify::new(),
            }),
            Config::default(),
        )
        .unwrap();
        assert!(matches!(
            interrupted.run(&plan, &cancel).await,
            Err(Error::Store(StoreError::Unavailable(_)))
        ));
        let receipt = journal.run(&plan, &cancel).await.unwrap();
        let installed = store.load(&plan.destination).await.unwrap().unwrap();
        assert_eq!(installed.state_revision, receipt.installed_revision);
        assert_eq!(installed.inbox.jobs[&retained_id].schedule, replacement);
        assert_eq!(installed.inbox.queue[0].envelope, occurrence);
        assert_eq!(
            installed.inbox.queue[0].job.as_ref().unwrap().token,
            retained.token
        );
    }

    #[tokio::test(start_paused = true)]
    async fn freeze_retry_uses_the_new_queue_and_cooldown_snapshot() {
        let plan = plan(None);
        let cancel = CancellationToken::new();
        let store = Arc::new(GatedStore {
            inner: Arc::new(MemoryStore::default()),
            scope: plan.source.clone(),
            write: std::sync::Mutex::new(Some(GatedWrite::Pause)),
            read_gate: std::sync::Mutex::new(Some(ReadGate::HandoffDestination)),
            dispatched: Notify::new(),
            resume: Notify::new(),
        });
        assert!(
            store
                .inner
                .compare_exchange(&plan.source, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let journal = Journal::new(store.clone(), Config::default()).unwrap();
        let run = journal.run(&plan, &cancel);
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => panic!("handoff returned before freeze: {result:?}"),
            () = store.dispatched.notified() => {}
        }
        let inbox = Inbox::new(store.inner.clone(), Default::default()).unwrap();
        let queued = queued_input(&plan.source, "concurrent");
        inbox.ingest(queued.clone()).await.unwrap();
        let mut admitted = store.inner.load(&plan.source).await.unwrap().unwrap();
        let expected = admitted.control();
        admitted.version += 1;
        let cooldown = Deadline::after(Duration::from_secs(60));
        admitted.state.cooldown_until = cooldown;
        assert!(
            store
                .inner
                .compare_exchange(&plan.source, Some(expected), &admitted, None)
                .await
                .unwrap()
        );
        store.resume.notify_one();

        run.await.unwrap();
        let retired = store.inner.load(&plan.source).await.unwrap().unwrap();
        assert_eq!(retired.version, admitted.version + 2);
        assert_eq!(retired.state_revision, admitted.state_revision + 1);
        assert_eq!(retired.fence, admitted.fence + 1);
        assert_eq!(retired.inbox.fence, admitted.inbox.fence + 1);
        assert_eq!(*retired.inbox.queue[0].envelope, queued);
        assert_eq!(retired.control().ready_at_ms(), None);
        assert_eq!(
            store
                .inner
                .load_state(&plan.destination)
                .await
                .unwrap()
                .unwrap()
                .state
                .cooldown_until,
            cooldown
        );
    }

    fn staged_send(delivery: crate::store::DeliveryState) -> crate::store::PendingOperation {
        use crate::{
            model::Message,
            plan::{Action, ActionReason, PlannedAction},
            store::{DeliveryState, PendingOperation},
        };
        PendingOperation {
            id: OperationId(Uuid::from_u128(2)),
            generation: 0,
            planned: PlannedAction {
                action: Action::Send {
                    message: Message::text("message", "hello"),
                },
                reason: ActionReason::NewMessage,
            },
            delivery,
            attempts: u32::from(delivery != DeliveryState::Ready),
            last_error: None,
            not_before_ms: Deadline::default(),
        }
    }

    #[tokio::test]
    async fn handoff_install_blocks_on_destination_render_work_without_reading_bodies() {
        use crate::store::{DeliveryState, HandoffReadiness};

        async fn check(store: Arc<dyn Store>) {
            let plan = plan(Some(0));
            for scope in [&plan.source, &plan.destination] {
                assert!(
                    store
                        .compare_exchange(scope, None, &Record::default(), None)
                        .await
                        .unwrap()
                );
            }
            let mut receipt_history = Metadata::default();
            let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
            receipt_history.record_install(&receipt).unwrap();
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let cancel = CancellationToken::new();
            let ready = store
                .load_handoff(&plan.destination)
                .await
                .unwrap()
                .unwrap();
            let mut control = ready.control;
            let mut unissued = State::default();
            unissued
                .pending
                .push_back(staged_send(DeliveryState::Ready));
            let mut uncertain = State::default();
            uncertain
                .pending
                .push_back(staged_send(DeliveryState::Uncertain));
            let reconcile = State {
                needs_reconcile: true,
                ..State::default()
            };
            let mut in_flight = State::default();
            in_flight
                .pending
                .push_back(staged_send(DeliveryState::InFlight));
            for (state, readiness) in [
                (unissued, HandoffReadiness::SourceOnly),
                (reconcile, HandoffReadiness::SourceOnly),
                (uncertain, HandoffReadiness::Blocked),
                (in_flight, HandoffReadiness::Blocked),
            ] {
                let mut proposed = StateRow { control, state };
                proposed.control.version += 1;
                assert!(
                    store
                        .compare_exchange_state(&plan.destination, control, &proposed, None, None)
                        .await
                        .unwrap()
                );
                let loaded = store
                    .load_handoff_destination(&plan.destination, Some(0), 1, 0)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(loaded.row.control.handoff_readiness, readiness);
                assert!(loaded.bodies.is_none());
                assert!(matches!(
                    store
                        .compare_exchange_handoff_install(
                            &plan.destination,
                            &loaded.row,
                            State::default(),
                            None,
                            receipt_history.clone(),
                            None
                        )
                        .await,
                    Err(StoreError::Conflict)
                ));
                assert!(matches!(
                    journal.run(&plan, &cancel).await,
                    Err(Error::Store(StoreError::Conflict))
                ));
                assert!(
                    journal
                        .inspect(&plan.source, plan.id, &cancel)
                        .await
                        .unwrap()
                        .is_none()
                );
                let unchanged = store.load_state(&plan.destination).await.unwrap().unwrap();
                assert_eq!(unchanged.control, loaded.row.control);
                assert_eq!(unchanged.state, proposed.state);
                control = unchanged.control;
            }
            assert!(
                !store
                    .compare_exchange_handoff_install(
                        &plan.destination,
                        &ready,
                        State::default(),
                        None,
                        receipt_history.clone(),
                        None
                    )
                    .await
                    .unwrap()
            );
            let mut settled = StateRow {
                control,
                state: State::default(),
            };
            settled.control.version += 1;
            assert!(
                store
                    .compare_exchange_state(&plan.destination, control, &settled, None, None)
                    .await
                    .unwrap()
            );
            let ready = store
                .load_handoff_destination(&plan.destination, Some(0), 1, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(ready.row.control.handoff_readiness, HandoffReadiness::Ready);
            assert!(ready.bodies.is_some_and(|bodies| bodies.inbox.is_some()));
            assert!(matches!(
                store
                    .compare_exchange_handoff_install(
                        &plan.destination,
                        &ready.row,
                        State {
                            needs_reconcile: true,
                            ..State::default()
                        },
                        None,
                        receipt_history,
                        None,
                    )
                    .await,
                Err(StoreError::Invalid(_))
            ));
            assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
        }

        check(Arc::new(MemoryStore::default())).await;
        #[cfg(feature = "redb")]
        {
            let dir = tempfile::tempdir().unwrap();
            check(Arc::new(
                crate::store::RedbStore::open(dir.path().join("store")).unwrap(),
            ))
            .await;
        }
    }

    #[tokio::test]
    async fn inserting_a_frozen_scope_cannot_hide_an_unresolved_send() {
        use crate::store::DeliveryState;

        let plan = plan(None);
        let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
        for confirmed in [false, true] {
            let mut outgoing = Outgoing::pending(
                plan.clone().into(),
                receipt.clone().into(),
                Deadline::default(),
            );
            if confirmed {
                outgoing.pending = None;
            }
            let mut source = Record {
                state_revision: plan.source_revision + 1,
                handoff: Metadata {
                    outgoing: Some(outgoing),
                    ..Metadata::default()
                },
                ..Record::default()
            };
            source
                .state
                .pending
                .push_back(staged_send(DeliveryState::Uncertain));
            let store = MemoryStore::default();
            assert!(matches!(
                store
                    .compare_exchange(&plan.source, None, &source, None)
                    .await,
                Err(StoreError::Corrupt(_))
            ));
            assert!(store.load_control(&plan.source).await.unwrap().is_none());
            // An unissued send belongs on the original scope and is not uncertain.
            source.state.pending[0] = staged_send(DeliveryState::Ready);
            assert!(
                store
                    .compare_exchange(&plan.source, None, &source, None)
                    .await
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn freeze_requires_room_for_the_abort_receipt() {
        let mut plan = plan(None);
        plan.id = OperationId(Uuid::from_u128(MAX_RECEIPTS as u128 + 1));
        let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
        let cancel = CancellationToken::new();
        let store = Arc::new(MemoryStore::default());
        let mut initial = Record::default();
        initial.handoff.aborted = (1..=MAX_RECEIPTS)
            .map(|n| Aborted {
                id: OperationId(Uuid::from_u128(n as u128)),
                digest: [0; 32],
            })
            .collect();
        let freeze = |handoff: &Metadata| Metadata {
            outgoing: Some(Outgoing::pending(
                plan.clone().into(),
                receipt.clone().into(),
                Deadline::default(),
            )),
            ..handoff.clone()
        };
        assert!(
            store
                .compare_exchange(&plan.source, None, &initial, None)
                .await
                .unwrap()
        );
        let full = store.load_handoff(&plan.source).await.unwrap().unwrap();
        assert!(matches!(
            store
                .compare_exchange_handoff(&plan.source, &full, freeze(&full.handoff), None)
                .await,
            Err(StoreError::Corrupt(_))
        ));
        initial.handoff.aborted.pop();
        let store = Arc::new(MemoryStore::default());
        assert!(
            store
                .compare_exchange(&plan.source, None, &initial, None)
                .await
                .unwrap()
        );
        let available = store.load_handoff(&plan.source).await.unwrap().unwrap();
        assert!(
            store
                .compare_exchange_handoff(
                    &plan.source,
                    &available,
                    freeze(&available.handoff),
                    None
                )
                .await
                .unwrap()
                .is_some()
        );
        let journal = Journal::new(store.clone(), Config::default()).unwrap();
        journal.abort(&plan.source, plan.id, &cancel).await.unwrap();
        let row = store.load_handoff(&plan.source).await.unwrap().unwrap();
        assert_eq!(row.handoff.aborted.len(), MAX_RECEIPTS);
        assert_eq!(
            row.handoff.aborted(plan.id).unwrap().digest,
            plan.digest(MAX_BYTES).unwrap()
        );
    }

    #[tokio::test]
    async fn confirmation_retries_a_definite_abort_but_stops_after_a_lost_acknowledgement() {
        for retryable in [true, false] {
            let plan = plan(None);
            let cancel = CancellationToken::new();
            let receipt = plan.receipt(plan.digest(MAX_BYTES).unwrap()).unwrap();
            let pending = Record {
                state_revision: 1,
                handoff: Metadata {
                    outgoing: Some(Outgoing::pending(
                        plan.clone().into(),
                        receipt.clone().into(),
                        Deadline::default(),
                    )),
                    ..Metadata::default()
                },
                ..Record::default()
            };
            let mut installed = Record {
                state_revision: receipt.installed_revision,
                ..Record::default()
            };
            installed.handoff.record_install(&receipt).unwrap();
            let store = Arc::new(GatedStore {
                inner: Arc::new(MemoryStore::default()),
                scope: plan.source.clone(),
                write: std::sync::Mutex::new(Some(GatedWrite::Reject(if retryable {
                    StoreError::Conflict
                } else {
                    StoreError::Unavailable("confirmation acknowledgement lost".into())
                }))),
                read_gate: Default::default(),
                dispatched: Notify::new(),
                resume: Notify::new(),
            });
            for (scope, row) in [(&plan.source, &pending), (&plan.destination, &installed)] {
                assert!(
                    store
                        .inner
                        .compare_exchange(scope, None, row, None)
                        .await
                        .unwrap()
                );
            }
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let result = journal.run(&plan, &cancel).await;
            if retryable {
                assert_eq!(result.unwrap(), receipt);
            } else {
                assert!(matches!(
                    result,
                    Err(Error::Store(StoreError::Unavailable(_)))
                ));
                assert!(matches!(
                    journal
                        .inspect(&plan.source, plan.id, &cancel)
                        .await
                        .unwrap(),
                    Some(Status::Frozen(_))
                ));
                assert_eq!(journal.run(&plan, &cancel).await.unwrap(), receipt);
            }
            assert_eq!(
                store
                    .load_handoff(&plan.source)
                    .await
                    .unwrap()
                    .unwrap()
                    .control
                    .version,
                1
            );
            assert_eq!(
                store.load_control(&plan.destination).await.unwrap(),
                Some(installed.control())
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_handoff_awaits_dispatched_writes_and_resumes_with_the_same_plan() {
        for install in [false, true] {
            let plan = plan(None);
            let cancel = CancellationToken::new();
            let store = Arc::new(GatedStore {
                inner: Arc::new(MemoryStore::default()),
                scope: if install {
                    plan.destination.clone()
                } else {
                    plan.source.clone()
                },
                write: std::sync::Mutex::new(Some(GatedWrite::Pause)),
                read_gate: Default::default(),
                dispatched: Notify::new(),
                resume: Notify::new(),
            });
            assert!(
                store
                    .inner
                    .compare_exchange(&plan.source, None, &Record::default(), None)
                    .await
                    .unwrap()
            );
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let run = journal.run(&plan, &cancel);
            tokio::pin!(run);
            tokio::select! {
                result = &mut run => panic!("handoff returned before dispatch: {result:?}"),
                () = store.dispatched.notified() => {}
            }
            cancel.cancel();
            tokio::select! { biased;
                result = &mut run => panic!("handoff returned without an acknowledgement: {result:?}"),
                () = async {} => {}
            }
            store.resume.notify_one();
            assert!(matches!(run.await, Err(Error::Cancelled)));

            let fresh = CancellationToken::new();
            assert!(matches!(
                journal.inspect(&plan.source, plan.id, &fresh).await.unwrap(),
                Some(Status::Frozen(frozen)) if frozen.as_ref() == &plan
            ));
            if install {
                assert!(matches!(
                    journal.abort(&plan.source, plan.id, &fresh).await,
                    Err(Error::Store(StoreError::Conflict))
                ));
            } else {
                assert!(store.load(&plan.destination).await.unwrap().is_none());
            }
            let receipt = journal.run(&plan, &fresh).await.unwrap();
            assert_eq!(receipt.installed_revision, 1);
            assert_eq!(journal.run(&plan, &fresh).await.unwrap(), receipt);
        }
    }

    #[tokio::test]
    async fn handoff_retries_confirmed_cas_aborts_but_not_unknown_write_outcomes() {
        for (install, retryable) in [(false, true), (false, false), (true, true), (true, false)] {
            let plan = plan(None);
            let cancel = CancellationToken::new();
            let rejection = if retryable {
                StoreError::Conflict
            } else {
                StoreError::Unavailable("write acknowledgement lost".into())
            };
            let store = Arc::new(GatedStore {
                inner: Arc::new(MemoryStore::default()),
                scope: if install {
                    plan.destination.clone()
                } else {
                    plan.source.clone()
                },
                write: std::sync::Mutex::new(Some(GatedWrite::Reject(rejection))),
                read_gate: Default::default(),
                dispatched: Notify::new(),
                resume: Notify::new(),
            });
            assert!(
                store
                    .inner
                    .compare_exchange(&plan.source, None, &Record::default(), None)
                    .await
                    .unwrap()
            );
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let result = journal.run(&plan, &cancel).await;
            if let Err(error) = &result {
                assert!(!retryable && matches!(error, Error::Store(StoreError::Unavailable(_))));
                assert!(store.load(&plan.destination).await.unwrap().is_none());
                let status = journal
                    .inspect(&plan.source, plan.id, &cancel)
                    .await
                    .unwrap();
                if install {
                    assert!(
                        matches!(status, Some(Status::Frozen(frozen)) if frozen.as_ref() == &plan)
                    );
                } else {
                    assert!(status.is_none());
                }
            } else {
                assert!(retryable);
            }
            let receipt = journal.run(&plan, &cancel).await.unwrap();
            if let Ok(first) = result {
                assert_eq!(first, receipt);
            }
            let installed = store.load(&plan.destination).await.unwrap().unwrap();
            assert_eq!(installed.state_revision, receipt.installed_revision);
            assert!(
                installed
                    .handoff
                    .incoming(&receipt, installed.state_revision)
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn aborted_receipts_remain_replayable_when_operation_ids_arrive_out_of_order() {
        let inner = Arc::new(MemoryStore::default());
        let cancel = CancellationToken::new();
        let mut plans = [plan(None), plan(None), plan(None)];
        assert!(
            inner
                .compare_exchange(&plans[0].source, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let journal = Journal::new(inner.clone(), Config::default()).unwrap();
        for ((i, plan), id) in plans.iter_mut().enumerate().zip([9, 3, 5]) {
            plan.id = OperationId(Uuid::from_u128(id));
            plan.source_revision = (i as u64) * 2;
            let store = Arc::new(GatedStore {
                inner: inner.clone(),
                scope: plan.destination.clone(),
                write: std::sync::Mutex::new(Some(GatedWrite::Reject(StoreError::Unavailable(
                    "paused before install".into(),
                )))),
                read_gate: Default::default(),
                dispatched: Notify::new(),
                resume: Notify::new(),
            });
            let interrupted = Journal::new(store, Config::default()).unwrap();
            assert!(matches!(
                interrupted.run(plan, &cancel).await,
                Err(Error::Store(StoreError::Unavailable(_)))
            ));
            journal.abort(&plan.source, plan.id, &cancel).await.unwrap();
        }
        for plan in plans {
            assert_eq!(
                journal
                    .inspect(&plan.source, plan.id, &cancel)
                    .await
                    .unwrap(),
                Some(Status::Aborted {
                    digest: plan.digest(MAX_BYTES).unwrap()
                }),
            );
            assert!(matches!(
                journal.run(&plan, &cancel).await,
                Err(Error::Aborted)
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn freeze_cas_retry_reports_only_an_exact_aborted_plan_as_aborted() {
        for exact in [true, false] {
            let plan = plan(None);
            let cancel = CancellationToken::new();
            let store = Arc::new(GatedStore {
                inner: Arc::new(MemoryStore::default()),
                scope: plan.source.clone(),
                write: std::sync::Mutex::new(Some(GatedWrite::Pause)),
                read_gate: Default::default(),
                dispatched: Notify::new(),
                resume: Notify::new(),
            });
            let source = Record::default();
            assert!(
                store
                    .inner
                    .compare_exchange(&plan.source, None, &source, None)
                    .await
                    .unwrap()
            );
            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            let run = journal.run(&plan, &cancel);
            tokio::pin!(run);
            tokio::select! {
                result = &mut run => panic!("handoff returned before dispatch: {result:?}"),
                () = store.dispatched.notified() => {}
            }

            // Commit a competing freeze before releasing the first runner's CAS.
            let mut competing = plan.clone();
            if !exact {
                competing
                    .data_changes
                    .insert("seed".into(), DataChange::Set(true.into()));
            }
            let receipt = competing
                .receipt(competing.digest(MAX_BYTES).unwrap())
                .unwrap();
            let recovery = Journal::new(store.inner.clone(), Config::default()).unwrap();
            let before = store
                .inner
                .load_handoff(&plan.source)
                .await
                .unwrap()
                .unwrap();
            assert!(
                recovery
                    .freeze_source(before, &competing, &receipt, &cancel)
                    .await
                    .unwrap()
                    .is_some()
            );
            recovery
                .abort(&plan.source, plan.id, &cancel)
                .await
                .unwrap();
            store.resume.notify_one();

            for result in [run.await, recovery.run(&plan, &cancel).await] {
                if exact {
                    assert!(matches!(result, Err(Error::Aborted)));
                } else {
                    assert!(matches!(result, Err(Error::Store(StoreError::Conflict))));
                }
            }
            assert!(store.inner.load(&plan.destination).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn projected_inbox_write_preserves_the_pending_handoffs_final_version() {
        let plan = plan(None);
        let digest = plan.digest(MAX_BYTES).unwrap();
        let cancel = CancellationToken::new();
        for confirm in [false, true] {
            let store = Arc::new(MemoryStore::default());
            let pending = Record {
                state_revision: 1,
                handoff: Metadata {
                    outgoing: Some(Outgoing::pending(
                        plan.clone().into(),
                        plan.receipt(digest).unwrap().into(),
                        Deadline::default(),
                    )),
                    ..Metadata::default()
                },
                ..Record::default()
            };
            assert!(
                store
                    .compare_exchange(&plan.source, None, &pending, None)
                    .await
                    .unwrap()
            );
            // Frozen sources may retain new admissions for explicit cleanup,
            // but neither a pending nor a settled handoff may be leased.
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            inbox
                .ingest(queued_input(&plan.source, "retired"))
                .await
                .unwrap();
            assert!(matches!(
                inbox.inspect_retired(&plan.source, plan.id).await,
                Err(StoreError::Conflict)
            ));
            store.set_version_for_test(&plan.source, u64::MAX - 2);
            let next = store
                .load_inboxes(std::slice::from_ref(&plan.source))
                .await
                .unwrap()
                .pop()
                .flatten()
                .unwrap();
            let initial = next.control;
            let mut claim = next.inbox.clone();
            claim.head_attempts = 1;
            claim.fence += 1;
            claim.lease = Some(Lease {
                token: LeaseToken {
                    owner: Uuid::new_v4(),
                    fence: claim.fence,
                },
                expires_at_ms: u64::MAX,
            });
            assert!(matches!(
                store
                    .compare_exchange_inbox(&plan.source, initial, &claim, None)
                    .await,
                Err(StoreError::Invalid(_))
            ));
            assert!(
                store
                    .compare_exchange_inbox(&plan.source, initial, &next.inbox, None)
                    .await
                    .unwrap()
            );

            let reserved = store.load_control(&plan.source).await.unwrap().unwrap();
            assert_eq!(reserved.version, u64::MAX - 1);
            assert!(matches!(
                store
                    .compare_exchange_inbox(&plan.source, reserved, &next.inbox, None)
                    .await,
                Err(StoreError::Invalid(_))
            ));
            let mut forged_expected = reserved;
            forged_expected.handoff_pending = false;
            assert!(
                !store
                    .compare_exchange_inbox(&plan.source, forged_expected, &next.inbox, None)
                    .await
                    .unwrap()
            );

            let journal = Journal::new(store.clone(), Config::default()).unwrap();
            if confirm {
                journal.run(&plan, &cancel).await.unwrap();
            } else {
                journal.abort(&plan.source, plan.id, &cancel).await.unwrap();
            }
            let settled = store.load_control(&plan.source).await.unwrap().unwrap();
            assert_eq!(settled.version, u64::MAX);
            assert_eq!(settled.frozen, confirm);
            assert!(!settled.handoff_pending);
        }
    }
}
