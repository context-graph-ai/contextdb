// Two background jobs share the memory that is set aside for background work.
//
// Questions: do they stay within it, does only one use the stack that is counted when the store
// opens, and does each keep saving? Sizes are small whole numbers and not bytes. Statements, helper
// threads, a changed limit and waits for the disk are left out.
//
// A look is one pass of the background worker over the jobs that have work. Both reads of a run
// that ends its step (is my place wanted, is the flag up) are one step here.
module background_jobs {
  pure val Stack = 2
  const Half: int
  const Whole: int
  const Mixed: bool
  pure val Peers = Set(0, 1)

  type Job = {
    phase: str, stack: int, extra: int, held: int, free: int, needed: int,
    beside: bool, refused: int, refusedBeside: bool, again: bool
  }
  type Scheduler = {
    jobs: List[Job], head: int, ready: List[int], allowance: bool, whole: bool,
    wake: bool, wakeOnReturn: bool, due: Set[int], retiring: Set[int],
    // looking: a look is under way. putOff: the flag that runs read. away and cutShort belong to
    // the look alone, as local variables do.
    looking: bool, putOff: bool, away: bool, cutShort: bool
  }
  var s: Scheduler

  // Both jobs have work. A pair is either two equal jobs, or a small one and a large one of a lower
  // priority.
  action init = {
    val j = { phase: "ready", stack: 0, extra: 0, held: 0, free: 0, needed: 0,
      beside: false, refused: 0, refusedBeside: false, again: false }
    s' = { jobs: [j, j], head: 0, ready: [], allowance: false, whole: false,
      wake: true, wakeOnReturn: false, due: Set(), retiring: Set(),
      looking: false, putOff: false, away: false, cutShort: false }
  }

  def job(i: int): Job = s.jobs[i]
  pure def priority(i: int): int = if (Mixed) i else 0
  pure def isSink(i: int): bool = Mixed and i == 0
  pure def pos(n: int): int = if (n < 0) 0 else n
  def using(j: Job): int = pos(j.stack - 1) + j.extra
  val used = using(job(0)) + using(job(1))
  def running(j: Job): bool = j.phase != "ready" and j.phase != "waiting"
  def waiting(i: int): bool = job(i).phase == "waiting"
  val active = Peers.filter(i => running(job(i))).size() + s.retiring.size()
  def asks(i: int, alone: bool): int = job(i).needed + (if (alone) 0 else Stack)
  def claim(i: int): int = if (running(job(i))) job(i).needed else 0
  def room(cap: int): int = pos(cap - used - claim(0) - claim(1))
  def aloneCandidate(i: int): bool = waiting(i) and job(i).beside and (
    asks(i, false) > Whole - Half
      or Peers.filter(k => running(job(k))).forall(k => priority(k) < priority(i))
  )
  val nextAlone = if (aloneCandidate(s.head)) s.head
    else if (aloneCandidate(1 - s.head)) 1 - s.head else -1
  def eligible(i: int, alone: bool): bool = job(i).phase == "ready" or (
    waiting(i) and (room(if (alone) Whole else Half) >= asks(i, alone)
      or (alone and job(i).beside) or s.due.contains(i))
  )
  val ordered = if (Mixed) [0, 1] else [s.head, 1 - s.head]

  // maintenance/background_worker.rs: listen
  // maintenance/jobs.rs: jobs_with_work, next_alone, ready
  // The look begins: the jobs that may start are chosen.
  action look = {
    val alone = active == 0
    all {
      not(s.looking),
      s.wake,
      s' = { ...s, ready: ordered.select(i => eligible(i, alone)
        and (nextAlone < 0 or (alone and i == nextAlone))),
        looking: true, away: false, cutShort: false,
        allowance: alone, wake: false, wakeOnReturn: Peers.exists(i => waiting(i)) }
    }
  }

  // maintenance/background_worker.rs: listen
  // The worker also looks when nothing woke it for a while.
  action poll = all {
    not(s.looking),
    not(s.wake),
    s' = { ...s, wake: true }
  }

  // maintenance/jobs.rs: ready, delay
  // A job that waits for memory tries again after a while, also when none was given back.
  action expire(i: int): bool = all {
    waiting(i),
    not(s.due.contains(i)),
    s' = { ...s, due: s.due.union(Set(i)), wake: true }
  }

  // maintenance/jobs.rs: start
  // The next chosen job. It is put off while another run has the whole room; else it starts, or is
  // refused memory and waits. One that had waited cuts the look short before jobs that matter less.
  action start(i: int): bool = {
    val j = job(i)
    val alone = s.allowance
    val bytes = pos(asks(i, alone) - room(Half))
    val admitted = alone or bytes == 0
    val remaining = s.ready.slice(1, s.ready.length())
    val mattersLess = remaining.select(k => priority(i) < priority(k))
    val cut = admitted and waiting(i) and mattersLess.length() > 0
    all {
      s.ready.length() > 0,
      s.ready[0] == i,
      s' = if (not(alone) and s.whole) { ...s, ready: remaining, away: true }
      else { ...s, ready: if (cut) [] else remaining, cutShort: s.cutShort or cut,
        allowance: false, due: s.due.exclude(Set(i)),
        jobs: s.jobs.replaceAt(i, { ...j,
          phase: if (admitted) "sample" else "waiting",
          stack: if (not(admitted)) 0 else if (alone) 1 else Stack + 1,
          beside: j.beside or not(admitted),
          again: admitted and j.needed > 0 and not(j.beside) }),
        whole: if (admitted) alone and (j.beside or bytes > 0) else s.whole,
        head: if (admitted) s.head else 1 - i,
        wake: s.wake or not(admitted) }
    }
  }

  // maintenance/background_worker.rs: listen
  // The look ends. Only here is the flag written.
  action endLook = all {
    s.looking,
    s.ready.length() == 0,
    s' = { ...s, looking: false, putOff: s.away or (s.cutShort and s.putOff) }
  }

  // maintenance/jobs.rs: steps
  // A step begins and notes what is in use.
  action sample(i: int): bool = all {
    job(i).phase == "sample",
    s' = { ...s, jobs: s.jobs.replaceAt(i,
      { ...job(i), phase: "grow", held: used, free: pos(Whole - used) }) }
  }

  // memory/mod.rs: take
  // memory/limit.rs: share
  // A step asks for memory: within the shared half, or within the whole when it is alone.
  action grow(i: int): bool = {
    val j = job(i)
    val bytes = if (Mixed and i == 1 and j.extra > 0) 3 else 1
    val cap = if (s.whole) Whole else Half
    all {
      j.phase == "grow",
      s' = { ...s, jobs: s.jobs.replaceAt(i,
        if (used + bytes <= cap) {
          ...j, extra: j.extra + bytes,
          phase: if (j.extra > 0 or (Mixed and i == 0)) "save" else "grow"
        } else {
          ...j, refused: pos(used + bytes - j.held), refusedBeside: not(s.whole),
          phase: "unwind"
        }) }
    }
  }

  // maintenance/jobs.rs: steps
  // The step commits and gives its memory back, which wakes the worker when a job waits for memory.
  action save(i: int): bool = all {
    job(i).phase == "save",
    s' = { ...s, jobs: s.jobs.replaceAt(i, { ...job(i), phase: "place", extra: 0 }),
      wake: s.wake or s.wakeOnReturn }
  }

  // memory/mod.rs: give_back
  // A refused step gives back what it had.
  action unwind(i: int): bool = all {
    job(i).phase == "unwind",
    s' = { ...s, jobs: s.jobs.replaceAt(i, { ...job(i), phase: "refused", extra: 0 }),
      wake: s.wake or (s.wakeOnReturn and job(i).extra > 0) }
  }

  // maintenance/jobs.rs: steps
  // After a refusal at the shared half, a run that is alone tries again with the whole room.
  action recordRefusal(i: int): bool = {
    val j = job(i)
    val retry = j.refusedBeside and active == 1
    val need = if (j.again and j.refused > 0 and j.free >= j.refused) j.free + 1 else j.refused
    all {
      j.phase == "refused",
      s' = { ...s, whole: s.whole or retry, jobs: s.jobs.replaceAt(i, {
        ...j, phase: if (retry) "sample" else "returnWait",
        needed: need, beside: j.refusedBeside, again: j.again and need > 0,
        held: 0, free: 0, refused: 0, refusedBeside: false }) }
    }
  }

  // maintenance/jobs.rs: steps, place_is_wanted
  // After a save the run goes on, or gives up its place.
  action place(i: int): bool = {
    val wanted = (waiting(1 - i) and priority(1 - i) <= priority(i)) or nextAlone >= 0
      or ((s.whole or isSink(i)) and s.putOff)
    all {
      job(i).phase == "place",
      s' = { ...s, jobs: s.jobs.replaceAt(i, { ...job(i),
        phase: if (wanted) "returnReady" else "sample",
        needed: 0, beside: false, again: false, held: 0, free: 0 }) }
    }
  }

  // memory/mod.rs: give_back
  // The run gives back the memory of its stack.
  action release(i: int): bool = {
    val j = job(i)
    all {
      j.phase == "returnWait" or j.phase == "returnReady",
      s' = { ...s, jobs: s.jobs.replaceAt(i, { ...j, stack: 0,
        phase: if (j.phase == "returnWait") "publishWait" else "publishReady" }),
        wake: s.wake or (s.wakeOnReturn and j.stack > 1) }
    }
  }

  // maintenance/jobs.rs: stands
  // The job is in the list again: ready, or waiting for memory.
  action publish(i: int): bool = {
    val j = job(i)
    all {
      j.phase == "publishWait" or j.phase == "publishReady",
      not(s.retiring.contains(i)),
      s' = { ...s, jobs: s.jobs.replaceAt(i, { ...j,
        phase: if (j.phase == "publishWait") "waiting" else "ready", again: false }),
        retiring: s.retiring.union(Set(i)), head: 1 - i, wake: true }
    }
  }

  // maintenance/jobs.rs: start
  // The thread of the run ends and wakes the worker.
  action exit(i: int): bool = all {
    s.retiring.contains(i),
    s' = { ...s, retiring: s.retiring.exclude(Set(i)), wake: true }
  }

  action listen = any { look, start(0), start(1), endLook }
  action worker(i: int): bool = any {
    sample(i), grow(i), save(i), unwind(i), recordRefusal(i), place(i), release(i), publish(i)
  }
  action step = any { listen, poll, expire(0), expire(1), worker(0), worker(1), exit(0), exit(1) }

  // ---- what must hold ----

  val onlyOneJobUsesTheIncludedStack = not(job(0).stack == 1 and job(1).stack == 1)
  val jobsStayWithinTheirMemory = used <= Whole
  val jobsThatShareStayWithinTheHalf = s.whole or used <= Half

  // Each thread goes on in the end, and a wait for memory ends.
  temporal fairThreads =
    weakFair(listen, s) and weakFair(worker(0), s) and weakFair(worker(1), s)
      and weakFair(exit(0), s) and weakFair(exit(1), s)
      and weakFair(expire(0), s) and weakFair(expire(1), s)
  temporal eachJobKeepsSaving = fairThreads.implies(
    always(eventually(job(0).phase == "save")) and always(eventually(job(1).phase == "save")))
}

module equalJobs {
  import background_jobs(Half = 2, Whole = 3, Mixed = false).*
}

module smallBesideLarge {
  import background_jobs(Half = 3, Whole = 5, Mixed = true).*
}
