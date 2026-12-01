//! Offset pagination for fixed collections and keyset pagination for changing data.
use std::{
    collections::{BTreeMap, btree_map::Range},
    iter::FusedIterator,
    num::NonZeroUsize,
    ops::Bound,
};

pub struct CollectionPage<'a, T> {
    pub items: &'a [T],
    pub index: usize,
    pub total_pages: usize,
    pub previous: Option<usize>,
    pub next: Option<usize>,
}

/// Clamps an out-of-date page index after collection shrinkage.
pub fn collection<T>(items: &[T], requested: usize, size: NonZeroUsize) -> CollectionPage<'_, T> {
    let total_pages = items.len().div_ceil(size.get());
    let index = requested.min(total_pages.saturating_sub(1));
    let start = index.saturating_mul(size.get()).min(items.len());
    let end = start.saturating_add(size.get()).min(items.len());
    CollectionPage {
        items: &items[start..end],
        index,
        total_pages,
        previous: index.checked_sub(1),
        next: (index + 1 < total_pages).then_some(index + 1),
    }
}

/// A lazy keyset page. Iteration borrows entries directly from the map.
#[must_use = "a page is lazy and does nothing unless consumed"]
pub struct CursorPage<'a, T> {
    range: Range<'a, String, T>,
    remaining: usize,
    last_key: Option<&'a str>,
    terminal_by_count: bool,
}

impl<'a, T> CursorPage<'a, T> {
    /// Return this page's last key if another page exists. Skips any unread
    /// entries in this page. Copy the key only if it must outlive the map
    /// borrow, for example before changing the map.
    pub fn next_cursor(mut self) -> Option<&'a str> {
        // An exclusive cursor can only reduce the number of available keys.
        if self.terminal_by_count {
            return None;
        }
        if self.remaining > 0 {
            let (key, _) = self.range.nth(self.remaining - 1)?;
            self.last_key = Some(key.as_str());
        }
        self.range.next()?;
        self.last_key
    }
}

impl<'a, T> Iterator for CursorPage<'a, T> {
    type Item = (&'a str, &'a T);

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let Some((key, value)) = self.range.next() else {
            self.remaining = 0;
            return None;
        };
        self.remaining -= 1;
        self.last_key = Some(key.as_str());
        Some((key.as_str(), value))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.remaining))
    }
}

impl<T> FusedIterator for CursorPage<'_, T> {}

/// Cursors are the last returned key. Inserting/removing earlier keys does not
/// shift the next page. Use signed callbacks or persisted workflow state for cursors.
pub fn by_key<'a, T>(
    items: &'a BTreeMap<String, T>,
    after: Option<&str>,
    size: NonZeroUsize,
) -> CursorPage<'a, T> {
    let start = after.map(Bound::Excluded).unwrap_or(Bound::Unbounded);
    CursorPage {
        range: items.range::<str, _>((start, Bound::Unbounded)),
        remaining: size.get().min(items.len()),
        last_key: None,
        terminal_by_count: size.get() >= items.len(),
    }
}
