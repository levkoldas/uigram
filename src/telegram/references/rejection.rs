//! Telegram reference-error selectors. Poll slots follow TDLib's
//! FileReferenceManager; they are not positions in a flattened list of files.
use crate::transport::TransportError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PollSlot {
    Attachment,
    Solution,
    Answer(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Selection {
    All,
    Item(usize),
    Cover(Option<usize>),
    Poll { slot: PollSlot, cover: bool },
}

fn suffix(value: &str) -> bool {
    matches!(value, "EXPIRED" | "INVALID" | "EMPTY")
}

fn index(value: &str) -> Option<usize> {
    if value.is_empty() || !value.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    usize::try_from(value.parse::<u32>().ok()?).ok()
}

pub(super) fn selection(error: &TransportError) -> Option<Selection> {
    let TransportError::Invalid(name) = error else {
        return None;
    };
    if name == "FILEREF_UPGRADE_NEEDED" {
        return Some(Selection::All);
    }
    let rest = name.strip_prefix("FILE_REFERENCE_")?;
    if suffix(rest) {
        return Some(Selection::All);
    }
    if rest.strip_prefix("COVER_").is_some_and(suffix) {
        return Some(Selection::Cover(None));
    }
    let (slot, tail) = if let Some(tail) = rest.strip_prefix("ATTACH_") {
        (PollSlot::Attachment, tail)
    } else if let Some(tail) = rest.strip_prefix("SOLUTION_") {
        (PollSlot::Solution, tail)
    } else if let Some(tail) = rest.strip_prefix("ANSWER_") {
        let (position, tail) = tail.split_once('_')?;
        (PollSlot::Answer(index(position)?), tail)
    } else {
        let (position, tail) = rest.split_once('_')?;
        if tail.strip_prefix("COVER_").is_some_and(suffix) {
            return index(position).map(|index| Selection::Cover(Some(index)));
        }
        return if suffix(tail) {
            index(position).map(Selection::Item)
        } else {
            None
        };
    };
    let (cover, tail) = tail
        .strip_prefix("COVER_")
        .map_or((false, tail), |tail| (true, tail));
    suffix(tail).then_some(Selection::Poll { slot, cover })
}

/// Grammers removes numeric words from RPC names. Restore only the known
/// positions so an answer's index cannot disappear during error normalization.
pub(crate) fn restore_name(name: String, value: Option<u32>) -> String {
    let Some(value) = value else {
        return name;
    };
    if let Some(tail) = name.strip_prefix("FILE_REFERENCE_ANSWER_")
        && suffix(tail.strip_prefix("COVER_").unwrap_or(tail))
    {
        return format!("FILE_REFERENCE_ANSWER_{value}_{tail}");
    }
    if let Some(tail) = name.strip_prefix("FILE_REFERENCE_")
        && suffix(tail.strip_prefix("COVER_").unwrap_or(tail))
    {
        return format!("FILE_REFERENCE_{value}_{tail}");
    }
    // Do not interpret a numeric selector lost by the SDK as an unindexed
    // named slot (for example, a malformed FILE_REFERENCE_ATTACH_0_EXPIRED).
    format!("{name}_{value}")
}
