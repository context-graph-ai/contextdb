// Three sinks always have events, and two of them can run at once.
//
// Question: does each sink keep getting turns? Memory, the commit lock and the events are left out.
//
// A look is one pass of the background worker over the jobs that have work.
module sink_turns {
  type Worker = {
    order: List[int], running: Set[int], ready: List[int], looking: bool, wake: bool,
    // putOff is the flag that runs read. away belongs to the look alone, as a local variable does.
    putOff: bool, away: bool,
    // The sink that ended a step just now, or -1.
    stepped: int
  }
  var s: Worker

  // policy.rs: SINK_RUNS
  pure val Places = 2

  action init = s' = {
    order: [0, 1, 2], running: Set(), ready: [], looking: false, wake: true,
    putOff: false, away: false, stepped: -1
  }

  // maintenance/background_worker.rs: listen
  // maintenance/jobs.rs: jobs_with_work
  action look = all {
    not(s.looking),
    s.wake,
    s' = { ...s, looking: true, wake: false, away: false, stepped: -1,
      ready: s.order.select(i => not(s.running.contains(i))) }
  }

  // maintenance/background_worker.rs: listen
  // maintenance/jobs.rs: sinks_full, start
  // The next sink starts, or is put off because every place is taken.
  action startNext = all {
    s.looking,
    s.ready.length() > 0,
    s' = if (s.away or s.running.size() >= Places) {
      ...s, ready: s.ready.tail(), away: true, stepped: -1
    } else {
      ...s, ready: s.ready.tail(), running: s.running.union(Set(s.ready[0])), stepped: -1
    }
  }

  // maintenance/background_worker.rs: listen
  // The look ends. Only here is the flag written.
  action endLook = all {
    s.looking,
    s.ready.length() == 0,
    s' = { ...s, looking: false, putOff: s.away, stepped: -1 }
  }

  // maintenance/background_worker.rs: listen
  // A job that matters more, back from its wait for memory, cuts a look short before the sinks. That
  // look did not see them, so it leaves the flag as it was.
  action cutLook = all {
    not(s.looking),
    s.wake,
    s' = { ...s, wake: false, putOff: s.putOff, stepped: -1 }
  }

  // maintenance/jobs.rs: steps
  // A step ends and its commit wakes the worker. The run gives up its place when the flag is up, and
  // its sink goes behind the others.
  action endStep(i: int): bool = all {
    s.running.contains(i),
    s' = if (s.putOff) {
      ...s, running: s.running.exclude(Set(i)), order: s.order.select(k => k != i).append(i),
      wake: true, stepped: i
    } else {
      ...s, wake: true, stepped: i
    }
  }

  // maintenance/background_worker.rs: listen
  // The worker also looks when nothing woke it for a while.
  action poll = all {
    not(s.looking),
    not(s.wake),
    s' = { ...s, wake: true, stepped: -1 }
  }

  action listen = any { look, startNext, endLook }
  action step = any { listen, cutLook, poll, endStep(0), endStep(1), endStep(2) }

  // ---- what must hold ----

  // Each thread goes on in the end, and not every look is cut short.
  temporal fairThreads = weakFair(listen, s)
    and weakFair(endStep(0), s) and weakFair(endStep(1), s) and weakFair(endStep(2), s)
    and always(eventually(s.looking))
  temporal eachSinkKeepsGettingTurns = fairThreads.implies(
    always(eventually(s.stepped == 0))
      and always(eventually(s.stepped == 1))
      and always(eventually(s.stepped == 2)))
}
