use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

// Don't hand Tokio a distant instant: its timer rounds the deadline forward
// and represents it as a millisecond tick relative to the runtime start.
pub(crate) const MAX_SLEEP: Duration = Duration::from_secs(86_400);

/// Convert a nonnegative Unix millisecond, including the final partial second.
pub(crate) fn unix_timestamp_at_ms(ms: u128) -> Option<jiff::Timestamp> {
    let ms = i64::try_from(ms).ok()?;
    // Jiff's millisecond constructor only checks through MAX's whole second.
    jiff::Timestamp::new(ms / 1_000, (ms % 1_000) as i32 * 1_000_000).ok()
}

/// Wall-clock epoch with monotonic advancement for deadlines within a process.
#[derive(Clone)]
pub(crate) struct Clock {
    epoch: Duration,
    start: tokio::time::Instant,
}

impl Clock {
    pub(crate) fn new() -> Self {
        Self {
            epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
            start: tokio::time::Instant::now(),
        }
    }

    pub(crate) fn now(&self) -> u64 {
        self.now_at(tokio::time::Instant::now())
    }

    pub(crate) fn now_at(&self, instant: tokio::time::Instant) -> u64 {
        self.sample_at(instant)
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    fn sample(&self) -> Duration {
        self.sample_at(tokio::time::Instant::now())
    }

    fn sample_at(&self, instant: tokio::time::Instant) -> Duration {
        // Preserve the wall clock's fractional millisecond so independent
        // controllers do not lose a different phase at startup.
        self.epoch
            .saturating_add(instant.saturating_duration_since(self.start))
    }

    pub(crate) fn now_nanos(&self) -> u128 {
        self.now_nanos_at(tokio::time::Instant::now())
    }

    pub(crate) fn now_nanos_at(&self, instant: tokio::time::Instant) -> u128 {
        self.sample_at(instant).as_nanos()
    }

    #[cfg(any(feature = "assets", test))]
    pub(crate) fn deadline_after(&self, delay: Duration) -> u64 {
        self.deadline_after_wide(delay)
            .try_into()
            .unwrap_or(u64::MAX)
    }

    pub(crate) fn deadline_after_wide(&self, delay: Duration) -> u128 {
        if delay.is_zero() {
            return u128::from(self.now());
        }
        rounded_deadline(self.sample(), delay)
    }

    /// Translate a durable epoch deadline using the same monotonic anchor.
    /// Dates before this clock was created map to its start (already elapsed).
    pub(crate) fn instant_at_ms(&self, epoch_ms: u64) -> Option<tokio::time::Instant> {
        self.start
            .checked_add(Duration::from_millis(epoch_ms).saturating_sub(self.epoch))
    }

    /// Sample eligibility and its proposed deadline at the same instant.
    pub(crate) fn now_and_deadline_after_wide(&self, delay: Duration) -> (u64, u128) {
        let sample = self.sample();
        let now = sample.as_millis().try_into().unwrap_or(u64::MAX);
        let deadline = if delay.is_zero() {
            u128::from(now)
        } else {
            rounded_deadline(sample, delay)
        };
        (now, deadline)
    }
}

fn rounded_deadline(sample: Duration, delay: Duration) -> u128 {
    // Round the absolute target up, not the delay relative to a floored now.
    (sample.as_nanos() + delay.as_nanos()).div_ceil(1_000_000)
}

/// Check the deadline before each poll. Preserve a result returned in the
/// poll that crosses the deadline; callers decide how to handle a late reply.
pub(crate) async fn before_deadline<F: Future>(
    deadline: tokio::time::Instant,
    work: F,
) -> Option<F::Output> {
    use std::{future::poll_fn, pin::Pin, task::Poll};
    use tokio::{
        task::coop::unconstrained,
        time::{Instant, Sleep},
    };

    let mut work = std::pin::pin!(work);
    let mut timer = std::pin::pin!(None::<Sleep>);
    let slice_end = |now: Instant| {
        now.checked_add(MAX_SLEEP)
            .map_or(deadline, |next| next.min(deadline))
    };
    poll_fn(|cx| {
        let now = Instant::now();
        if now >= deadline {
            return Poll::Ready(None);
        }
        if let Poll::Ready(result) = work.as_mut().poll(cx) {
            return Poll::Ready(Some(result));
        }
        if timer.as_ref().get_ref().is_none() {
            timer.set(Some(tokio::time::sleep_until(slice_end(now))));
        }
        let mut timer = timer
            .as_mut()
            .as_pin_mut()
            .expect("installed deadline timer");
        loop {
            // Only the timer is unconstrained. The work may have spent the
            // task's remaining budget before its timeout waker was registered.
            if Pin::new(&mut unconstrained(timer.as_mut()))
                .poll(cx)
                .is_pending()
            {
                return Poll::Pending;
            }
            let now = Instant::now();
            if now >= deadline {
                return Poll::Ready(None);
            }
            timer.as_mut().reset(slice_end(now));
        }
    })
    .await
}

pub(crate) enum DispatchInterrupted {
    Before(&'static str),
    During(&'static str),
}

/// Poll a claimed effect only while it still has time and is not cancelled.
/// Once work has been polled, interruption cannot prove it had no effect.
pub(crate) async fn dispatch_before<T>(
    deadline: tokio::time::Instant,
    cancel: &CancellationToken,
    work: impl AsyncFnOnce(&CancellationToken) -> T,
) -> Result<T, DispatchInterrupted> {
    let child = cancel.child_token();
    let _guard = child.drop_guard_ref();
    let mut polled = false;
    let reason = tokio::select! { biased;
        _ = cancel.cancelled() => "cancelled",
        result = before_deadline(deadline, async {
            polled = true;
            work(&child).await
        }) => match result {
            Some(result) => return Ok(result),
            None => "timed out",
        },
    };
    Err(if polled {
        DispatchInterrupted::During(reason)
    } else {
        DispatchInterrupted::Before(reason)
    })
}

/// Wait for an absolute deadline, using the same bounds as other timer waits.
pub(crate) async fn sleep_until(deadline: tokio::time::Instant) {
    let _ = before_deadline(deadline, std::future::pending::<()>()).await;
}

/// Wait for an unbounded server delay without overflowing the timer range.
pub(crate) async fn sleep_full(delay: Duration) {
    sleep_after(tokio::time::Instant::now(), delay).await;
}

/// Wait for a duration measured from an earlier monotonic observation.
pub(crate) async fn sleep_after(started: tokio::time::Instant, delay: Duration) {
    loop {
        let remaining = delay.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return;
        }
        tokio::time::sleep(remaining.min(MAX_SLEEP)).await;
    }
}
