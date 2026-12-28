// One event is on its way to a sink while another program goes on writing.
//
// Questions: does the sink get the event, and is what it gets still true when it gets it? The writer
// is of one kind for a whole run: it writes other rows, it writes the row that the sink reads, or
// it purges other rows. Left out: more than one event or sink, their order, crashes, failing code,
// and an event that a PURGE itself removes.
module event_delivery {
  type State = {
    input: str,
    writerKind: str,
    phase: str,
    queue: List[str],
    quiet: bool,
    liveValue: int,
    boundValue: int,
    // Since the input was prepared: another commit happened, and one of them was a PURGE.
    overtaken: bool,
    purged: bool,
    writePulse: bool,
    deliveredValue: int,
    liveAtDelivery: int,
  }

  var s: State

  // maintenance/event_delivery/sql.rs: run_step
  // maintenance/event_delivery.rs: advance
  // Start with one owed event and cross each input with each writer kind.
  // For a principal, 1 means allowed and 0 means hidden at admission.
  action init = {
    nondet input = Set("live", "saved", "principal").oneOf()
    nondet writerKind = Set("unrelated", "relevant", "purge").oneOf()
    s' = {
      input: input, writerKind: writerKind,
      phase: "ready", queue: List(), quiet: false,
      liveValue: if (input == "principal") 1 else 0, boundValue: -1, overtaken: false, purged: false, writePulse: false,
      deliveredValue: -1, liveAtDelivery: -1,
    }
  }

  // maintenance/event_delivery/sql.rs: bind
  // maintenance/event_delivery/choose.rs: prepare
  // Initial preparation uses a snapshot. A saved SQL value is encoded as 2.
  action bindInput = all {
    s.phase == "ready",
    s' = { ...s,
      phase: "bound", overtaken: false, purged: false,
      boundValue: if (s.input == "saved") 2 else s.liveValue,
    },
  }

  // commit/lock.rs: acquire_commit_lock_for_job, acquire_commit_lock_for_delivery
  action requestSink = all {
    s.phase == "bound",
    s' = { ...s, phase: "queued", queue: s.queue.append("sink") },
  }

  // commit/lock.rs: acquire_commit_lock
  // At most one request from this writer at a time.
  action requestWriter = all {
    not(s.quiet),
    not(s.queue.indices().exists(i => s.queue[i] == "writer")),
    s' = { ...s, queue: s.queue.append("writer") },
  }

  val queueHead = if (s.queue.length() == 0) "empty" else s.queue[0]

  // commit/transaction.rs: finish_commit
  // commit/lock.rs: leave
  // The writer publishes and leaves the lock in one step, because nothing between the two can change
  // the order of commits.
  action commitWriter = all {
    queueHead == "writer",
    s' = { ...s,
      queue: s.queue.tail(),
      liveValue: if (s.writerKind == "relevant") 1 - s.liveValue else s.liveValue,
      overtaken: true,
      purged: s.purged or s.writerKind == "purge",
      writePulse: not(s.writePulse),
    }
  }

  // commit/lock.rs: acquire
  // The sink stays at the head of the queue until it leaves the lock.
  action takeSinkTurn = all {
    s.phase == "queued",
    queueHead == "sink",
    s' = { ...s, phase: "holding" }
  }

  // maintenance/event_delivery.rs: current
  // A PURGE since the input was prepared turns the delivery away, saved input too: it may hold what
  // was purged. No writer here changes the schema, the place of the sink or its connection.
  val canKeepPosition = not(s.purged)
  val mustPrepareAgain = s.overtaken and s.input != "saved"

  // maintenance/event_delivery/sql.rs: run_step
  // maintenance/event_delivery.rs: save
  // Under the commit lock, the choice of the event is checked and live input is read again.
  action revalidate = all {
    s.phase == "holding",
    s' = if (canKeepPosition) {
      { ...s, phase: "validated",
        boundValue: if (mustPrepareAgain) s.liveValue else s.boundValue }
    } else {
      { ...s, phase: "rejected" }
    },
  }

  // maintenance/event_delivery/sql.rs: run_step
  // maintenance/event_delivery.rs: save
  // maintenance/jobs.rs: stopped_by, go_on
  // For SQL this commits output and position. For a callback this settles
  // the admission decision: hand out a ticket or mark the event NotVisible.
  action resolveSink = all {
    s.phase.in(Set("validated", "rejected")),
    s' = if (s.phase == "validated") {
      { ...s, phase: "settled", queue: s.queue.tail(),
        deliveredValue: s.boundValue, liveAtDelivery: s.liveValue }
    } else {
      { ...s, phase: "ready", queue: s.queue.tail(), overtaken: false, purged: false }
    },
  }

  // The other program stops writing. A write that it already asked for can still finish.
  action stopRequesting = all {
    not(s.quiet),
    s' = { ...s, quiet: true },
  }

  // Nothing happens for a while. The premise of fair execution below keeps that from lasting for ever.
  action wait = s' = s

  action step = any {
    bindInput, requestSink, requestWriter, commitWriter, takeSinkTurn,
    revalidate, resolveSink, stopRequesting, wait,
  }

  // ---- what must hold ----

  temporal fairExecution = and {
    weakFair(bindInput, s),
    weakFair(requestSink, s),
    weakFair(commitWriter, s),
    weakFair(takeSinkTurn, s),
    weakFair(revalidate, s),
    weakFair(resolveSink, s),
  }

  temporal endlessCompetingWrites = and {
    always(eventually(s.writePulse)),
    always(eventually(not(s.writePulse))),
  }

  temporal purgedInputIsNeverUsed = always(not(s.phase == "validated" and s.purged))

  val liveValueIsCurrent = or {
    s.input != "live",
    s.phase != "settled",
    s.deliveredValue == s.liveAtDelivery,
  }

  temporal mySinkNeverUsesAStaleLiveValue = always(liveValueIsCurrent)

  // A writer that purges without end can hold a delivery off for ever, so the promises to deliver
  // beside a busy writer are for one that writes other rows.
  temporal liveInputEventuallyDeliversAmidUnrelatedWrites =
    and { fairExecution, endlessCompetingWrites, s.input == "live", s.writerKind == "unrelated" }
      implies eventually(s.phase == "settled")

  temporal savedInputEventuallyDeliversAmidUnrelatedWrites =
    and { fairExecution, endlessCompetingWrites, s.input == "saved", s.writerKind == "unrelated" }
      implies eventually(s.phase == "settled")

  temporal mySinkEventuallyDeliversAfterTheWriterStops =
    and { fairExecution, eventually(s.quiet), s.input != "principal" }
      implies eventually(s.phase == "settled")

  temporal myCallbackUsesTheGrantAtAdmission = always(or {
    s.input != "principal",
    s.phase != "settled",
    s.deliveredValue == s.liveAtDelivery,
  })

  temporal myCallbackIsAdmittedAmidUnrelatedWrites =
    and { fairExecution, endlessCompetingWrites, s.input == "principal", s.writerKind == "unrelated" }
      implies eventually(and { s.phase == "settled", s.deliveredValue == 1 })

  temporal myCallbackAdmissionIsDecidedAfterTheWriterStops =
    and { fairExecution, eventually(s.quiet), s.input == "principal" }
      implies eventually(s.phase == "settled")
}
