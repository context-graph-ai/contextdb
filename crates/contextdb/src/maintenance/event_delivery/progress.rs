//! Move the saved place only for completed deliveries. A refusal leaves the event at the head.
use super::*;
use crate::types::{Damage, excerpt};

impl Delivery {
    pub(super) fn in_flight(&self) -> bool {
        self.pending
            .is_some_and(|p| p.state == PendingState::InFlight)
    }

    pub(super) fn done(
        &self,
        changes: &mut ChangeSet,
        position: &mut SinkPosition,
        by: DoneBy,
        now: i64,
        pinned: bool,
    ) -> Result<()> {
        let id = self.id.borrowed();
        if self.pending.is_some() {
            changes.remove_pending(id)?;
        }
        let mut next = self.next;
        if next > 0 {
            let view = changes.base().clone();
            view.with_event(id.event, |bytes| {
                for (at, r) in view
                    .read_event(bytes)?
                    .routes()
                    .enumerate()
                    .skip(self.next as usize)
                {
                    if r.sink != id.sink {
                        continue;
                    }
                    let later = PendingId {
                        route: r.route,
                        ..id
                    };
                    if changes
                        .staged_pending(later)?
                        .is_some_and(|p| p.state == PendingState::Skipped)
                    {
                        changes.remove_pending(later)?;
                    } else {
                        next = at as u32;
                        return Ok(());
                    }
                }
                next = 0;
                Ok(())
            })?;
        }
        position
            .done(by, id.event, next, self.bill, now)
            .ok_or_else(|| changes.damaged(Damage::SinkPosition))?;
        if pinned {
            changes.released.record(id.event)?;
        }
        changes.put_sink_position(id.sink, position)
    }

    pub(super) fn fail(
        &self,
        changes: &mut ChangeSet,
        position: &mut SinkPosition,
        limit: Option<std::num::NonZeroU32>,
        failure: ReportedFailure,
    ) -> Result<JobState> {
        let id = self.id.borrowed();
        let mut pending = self.pending.unwrap_or(PendingDelivery::FRESH);
        pending.attempts = pending.attempts.saturating_add(1);
        pending.state = if failure.kind() == DeliveryFailure::Uncertain {
            PendingState::Uncertain
        } else {
            PendingState::Idle
        };
        changes.put_pending(id, pending)?;
        position.last_failure = Some(failure.kind());
        position.suspended = failure.count(&mut position.failures_in_a_row, limit);
        changes.put_sink_position(id.sink, position)?;
        Ok(JobState::Failed(Failure::Reported(failure)))
    }
}

pub(crate) fn skip_event(
    changes: &mut ChangeSet,
    sink: &str,
    event: EventId,
    route: Option<&str>,
    now: i64,
) -> Result<()> {
    let wrong = |at| Error::SinkNotAtEvent {
        sink: excerpt(sink),
        event_id: event,
        at,
    };
    let mut position = changes.staged_position(sink)?.ok_or_else(|| wrong(None))?;
    let mut first = choose::head(changes, sink, &position)?.ok_or_else(|| wrong(None))?;
    if first.id.event != event {
        return Err(wrong(Some(first.id.event)));
    }
    if let Some(route) = route
        && first.id.route != route
    {
        let view = changes.base().clone();
        let mut skipped = false;
        view.with_event(event, |bytes| {
            let id = PendingId { sink, event, route };
            if view
                .read_event(bytes)?
                .routes()
                .skip(position.route(event) as usize)
                .any(|r| r.sink == sink && r.route == route)
                && changes.staged_pending(id)?.is_none()
            {
                changes.put_pending(
                    id,
                    PendingDelivery {
                        attempts: 0,
                        state: PendingState::Skipped,
                    },
                )?;
                position
                    .settle_missed(first.bill)
                    .ok_or_else(|| changes.damaged(Damage::SinkPosition))?;
                changes.put_sink_position(sink, &position)?;
                skipped = true;
            }
            Ok(())
        })?;
        if !skipped {
            return Err(wrong(Some(event)));
        }
    } else {
        if first.in_flight() {
            changes.void_sinks.insert(sink.into(), None);
        }
        loop {
            first.done(changes, &mut position, DoneBy::SkipEvent, now, true)?;
            if route.is_some() || position.next() != event {
                break;
            }
            let Some(next) = choose::head(changes, sink, &position)? else {
                break;
            };
            first = next;
        }
    }
    changes.retention_changed = true;
    Ok(())
}
