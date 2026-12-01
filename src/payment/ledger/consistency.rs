use super::{Product, Snapshot, history::Evidence, review};
use crate::{
    event::{Envelope, Event, RawFormat},
    model::Peer,
    payment::Payment,
    stars::Transaction,
    transport::RawResponse,
};
use std::{collections::HashMap, hash::Hash};

// A missing field is a wildcard. Each column must agree among the rows that
// actually assert it; in particular, service refunds assert neither payer nor
// product, and only eligible payments assert an amount.
#[derive(Default)]
struct Constraints<'a> {
    currency: Option<&'a str>,
    payload: Option<&'a [u8]>,
    payer: Option<Peer>,
    product: Option<Product>,
    amount_nanos: Option<i128>,
}

impl<'a> Constraints<'a> {
    fn service(row: &'a Envelope) -> Self {
        let Event::Payment {
            payment, sender, ..
        } = &row.event
        else {
            unreachable!("validated payment evidence");
        };
        match payment.as_ref() {
            Payment::Received(payment) => Self {
                currency: Some(&payment.currency),
                payload: Some(&payment.payload),
                payer: *sender,
                product: Some(Product::Invoice),
                amount_nanos: Some(i128::from(payment.total_amount) * 1_000_000_000),
            },
            Payment::Refunded(refund) => Self {
                currency: Some(&refund.currency),
                payload: refund.payload.as_deref(),
                ..Self::default()
            },
        }
    }

    fn history(row: &'a Transaction) -> Option<Self> {
        let facts = Evidence::facts_for(row).ok()?;
        Some(Self {
            currency: Some("XTR"),
            payload: facts.payload.map(|payload| payload.as_ref()),
            payer: Some(Peer::User(facts.payer.0)),
            product: facts.product,
            amount_nanos: facts.exact_payment_amount(),
        })
    }

    fn include(&mut self, other: Self) -> bool {
        fn agree<T: Copy + Eq>(known: &mut Option<T>, observed: Option<T>) -> bool {
            match (*known, observed) {
                (Some(a), Some(b)) => a == b,
                (None, Some(_)) => {
                    *known = observed;
                    true
                }
                (_, None) => true,
            }
        }
        agree(&mut self.currency, other.currency)
            && agree(&mut self.payload, other.payload)
            && agree(&mut self.payer, other.payer)
            && agree(&mut self.product, other.product)
            && agree(&mut self.amount_nanos, other.amount_nanos)
    }
}

fn same_event(a: &Envelope, b: &Envelope) -> bool {
    a.event == b.event && a.actor == b.actor
}

pub(super) fn same_service(a: &Envelope, b: &Envelope) -> bool {
    a.id == b.id && a.scope == b.scope && same_event(a, b)
}

// Include the raw format (and native layer), just as RawResponse equality does.
// HashMap resolves hash collisions by comparing the entire byte slice.
fn raw_identity(row: &Transaction) -> Option<(Option<u32>, &[u8])> {
    row.raw.as_ref().map(|RawResponse { format, bytes }| {
        let layer = match format {
            RawFormat::Mtproto { layer } => Some(*layer),
            RawFormat::BotApi => None,
        };
        (layer, bytes.as_ref())
    })
}

// None from checked_key means the row contradicts the accumulated constraints.
// For a repeated key, equality with one representative is enough.
fn conflicting_identities<'a, Row: 'a, Key: Eq + Hash>(
    mut rows: impl Iterator<Item = &'a Row>,
    mut checked_key: impl FnMut(&'a Row) -> Option<Key>,
    same: impl Fn(&Row, &Row) -> bool,
) -> bool {
    let Some(first) = rows.next() else {
        return false;
    };
    let Some(key) = checked_key(first) else {
        return true;
    };
    // A single row needs checking, but cannot have an identity collision.
    let Some(second) = rows.next() else {
        return false;
    };
    // Payment and refund pairs need one comparison, not a hash table.
    let Some(third) = rows.next() else {
        return checked_key(second).is_none_or(|other| key == other && !same(first, second));
    };
    let mut seen = HashMap::from([(key, first)]);
    [second, third].into_iter().chain(rows).any(|row| {
        checked_key(row).is_none_or(|key| {
            seen.insert(key, row)
                .is_some_and(|previous| !same(previous, row))
        })
    })
}

pub(super) fn conflicts(snapshot: &Snapshot) -> bool {
    let mut constraints = Constraints::default();
    conflicting_identities(
        snapshot.accepted_observations(),
        |row| {
            constraints
                .include(Constraints::service(row))
                .then_some((&row.scope, &row.id))
        },
        same_event,
    ) || conflicting_identities(
        snapshot.accepted_history().map(Evidence::transaction),
        |row| {
            constraints
                .include(Constraints::history(row)?)
                .then_some(raw_identity(row))
        },
        Transaction::same_projection,
    )
}

// The decoded accepted prefix was already checked for consistency. These
// append paths include its constraints but test identity only against the
// candidate, avoiding a second pair of indexes.
pub(super) fn conflicts_with_service(snapshot: &Snapshot, row: &Envelope) -> bool {
    let mut observed = Constraints::service(row);
    snapshot.accepted_observations().any(|previous| {
        (row.id == previous.id && row.scope == previous.scope && !same_event(previous, row))
            || !observed.include(Constraints::service(previous))
    }) || snapshot
        .accepted_history()
        .map(Evidence::transaction)
        .any(|previous| Constraints::history(previous).is_none_or(|terms| !observed.include(terms)))
}

pub(super) enum HistoryAdmission {
    Duplicate,
    Append { held: bool },
}

pub(super) fn history_admission(snapshot: &Snapshot, row: &Transaction) -> HistoryAdmission {
    let identity = raw_identity(row);
    let mut constraints = if snapshot.held {
        None
    } else {
        Constraints::history(row)
    };
    for (index, evidence) in snapshot.history.iter().enumerate() {
        let previous = evidence.transaction();
        let Some(observed) = constraints
            .as_mut()
            .filter(|_| review::use_history(&snapshot.reviews, index))
        else {
            // Excluded evidence still suppresses exact replays.
            if previous == row {
                return HistoryAdmission::Duplicate;
            }
            continue;
        };
        if identity == raw_identity(previous) {
            if previous.same_projection(row) {
                return HistoryAdmission::Duplicate;
            }
            constraints = None;
        } else if Constraints::history(previous).is_none_or(|terms| !observed.include(terms)) {
            constraints = None;
        }
    }
    HistoryAdmission::Append {
        held: constraints.is_none_or(|mut observed| {
            snapshot
                .accepted_observations()
                .any(|row| !observed.include(Constraints::service(row)))
        }),
    }
}
