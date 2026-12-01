use super::{Entity, MAX_ENTITIES, Text, Utf16Offsets};
use crate::event::RawUpdate;
use crate::model::ValidationError;
use serde::{Deserialize, Serialize};

/// Known formatting is directly usable. Unsupported entities remain individually
/// decodable; the envelope also retains their original ordering and complete wire
/// payload. This is received data, not validation for sending the text again.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    pub text: Text,
    pub unmapped_entities: Vec<RawUpdate>,
}
impl Received {
    pub(crate) fn validate_ranges(&self) -> Result<(), ValidationError> {
        validate_ranges(
            &self.text.plain,
            &self.text.entities,
            self.unmapped_entities.len(),
            |entity| (entity.offset, entity.length),
        )
    }

    /// Separate the existing plain string from its observations without cloning it.
    pub fn into_parts(self) -> (String, ReceivedEntities) {
        (
            self.text.plain,
            ReceivedEntities {
                known: self.text.entities,
                unmapped: self.unmapped_entities,
            },
        )
    }
}

/// Received entity observations for an event's existing plain text. Unknown
/// constructors stay opaque; the envelope retains their original ordering.
/// Validation checks resource bounds and UTF-16 ranges, not outgoing formatting
/// policies or whether the caller is authorized to act on the text.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceivedEntities {
    pub known: Vec<Entity>,
    pub unmapped: Vec<RawUpdate>,
}
impl ReceivedEntities {
    /// Check known [Telegram UTF-16 boundaries](https://core.telegram.org/api/entities).
    /// Ordered, disjoint ranges need O(C + E) time and O(1) auxiliary space.
    /// An ASCII prefix covering all endpoints needs no sorting or allocation.
    /// For larger suffixes, any BMP prefix covering those endpoints also suffices.
    /// Otherwise an overlapping or reordered suffix of U entities adds
    /// O(U log U) time and O(U) space; up to eight entities fit on the stack.
    pub fn validate(&self, plain: &str) -> Result<(), ValidationError> {
        validate_ranges(plain, &self.known, self.unmapped.len(), |entity| {
            (entity.offset, entity.length)
        })
    }
}

// Wire adapters still know the offsets of otherwise opaque entities. Check
// them before the projection loses that information.
#[cfg(any(feature = "bot-api", feature = "telegram"))]
pub(crate) fn validate_opaque_ranges(
    plain: &str,
    ranges: &[(u32, u32)],
) -> Result<(), ValidationError> {
    validate_ranges(plain, ranges, 0, |range| *range)
}

fn validate_ranges<T>(
    plain: &str,
    known: &[T],
    unmapped_count: usize,
    bounds: impl Fn(&T) -> (u32, u32),
) -> Result<(), ValidationError> {
    let count = known.len().saturating_add(unmapped_count);
    if count > MAX_ENTITIES {
        return Err(ValidationError::EntityCount {
            actual: count,
            maximum: MAX_ENTITIES,
        });
    }
    let end = |offset: u32, length: u32| {
        if length == 0 {
            return Err(ValidationError::EntityBounds);
        }
        offset
            .checked_add(length)
            .ok_or(ValidationError::EntityBounds)
    };
    let mut offsets = Utf16Offsets::new(plain);
    let mut previous_end = 0;
    let mut previous_byte = 0;
    let mut remaining = known;
    while let Some((entity, rest)) = remaining.split_first() {
        let (offset, length) = bounds(entity);
        if offset < previous_end {
            break;
        }
        let end = end(offset, length)?;
        offsets.byte_at(offset)?;
        previous_byte = offsets.byte_at(end)?;
        previous_end = end;
        remaining = rest;
    }
    if !remaining.is_empty() {
        const INLINE_RANGES: usize = 8;
        let check_bmp = remaining.len() > INLINE_RANGES;
        let ascii_prefix = previous_byte == previous_end as usize;
        // Only supplementary scalars use two UTF-16 units. If the prefix
        // already crossed one, leave the remaining endpoints to the sort.
        if ascii_prefix
            || (check_bmp && plain[..previous_byte].chars().count() == previous_end as usize)
        {
            let last = remaining.iter().try_fold(previous_end, |last, entity| {
                let (offset, length) = bounds(entity);
                end(offset, length).map(|end| last.max(end))
            })?;
            if ascii_prefix
                && plain
                    .as_bytes()
                    .get(previous_byte..last as usize)
                    .ok_or(ValidationError::EntityBounds)?
                    .is_ascii()
            {
                return Ok(());
            }
            if check_bmp {
                let last_byte = offsets.clone().byte_at(last)?;
                if plain[previous_byte..last_byte].chars().count() == (last - previous_end) as usize
                {
                    return Ok(());
                }
            }
        }

        // Received formatting may be reordered, nested or crossing.
        // Sort just the unchecked endpoints, without changing observations.
        let mut inline = [[0; 2]; INLINE_RANGES];
        let mut heap;
        let pairs = if let Some(pairs) = inline.get_mut(..remaining.len()) {
            pairs
        } else {
            heap = vec![[0; 2]; remaining.len()];
            &mut heap
        };
        for (pair, entity) in pairs.iter_mut().zip(remaining) {
            let (offset, length) = bounds(entity);
            *pair = [offset, end(offset, length)?];
        }
        let boundaries = pairs.as_flattened_mut();
        boundaries.sort_unstable();
        // Only endpoints behind the checked cursor need to revisit the prefix.
        let split = boundaries.partition_point(|&boundary| boundary < previous_end);
        let (earlier, later) = boundaries.split_at(split);
        let mut earlier_offsets = Utf16Offsets::new(plain);
        for &boundary in earlier {
            earlier_offsets.byte_at(boundary)?;
        }
        for &boundary in later {
            offsets.byte_at(boundary)?;
        }
    }
    Ok(())
}
impl std::fmt::Debug for ReceivedEntities {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedEntities")
            .field("known", &self.known.len())
            .field("unmapped", &self.unmapped.len())
            .finish()
    }
}
impl std::fmt::Debug for Received {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Received")
            .field("entities", &self.text.entities.len())
            .field("unmapped_entities", &self.unmapped_entities.len())
            .finish_non_exhaustive()
    }
}
