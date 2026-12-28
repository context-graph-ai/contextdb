// Three threads write, get their answer and write again for ever. The commits of small writes wait
// for the disk together, and the last of such a group saves them all.
//
// Questions: is everybody answered, though others come for ever, the disk refuses and code panics?
// Does nobody hear of a commit before it is on the disk? Does nobody hear "not saved" while one who
// stood in the line before could still save it? Left out: waits for a callback, reads that end to give
// room, an unfinished PURGE, a crash, and a panic within the storage library's own commit.
module group_commit {
  import line.* from "./line"
  type Thread = {
    // away: it has its answer. job: a job that waits for the one place of a job in the line. line: it
    // stands in the line. waits: it has let go of the lock and waits for the disk, and may stand in
    // the line once more to save the group.
    phase: str,
    // Its number in the line, or 0, and the last number given out when it let go of the lock.
    number: int, lastInLine: int,
    // Who of those that stood in the line at that moment still stands there. Only a promise reads it.
    before: Set[int],
    // The newest commit that its answer rests on: its own, or one whose row refused it.
    restsOn: int,
    // Since it began to wait: a wait for the disk has ended well. Somebody woke it.
    ended: bool, awake: bool
  }
  type Store = {
    threads: int -> Thread,
    line: Queue,
    // The last of those who stepped in that the disk refused.
    lastRefused: int,
    // What the first in the line does with the lock.
    at: str,
    // The numbers of commits: the newest, the newest on the disk, the one that reads begin from, and
    // the last one told to sinks and subscribers. untold is what they are still to hear.
    newest: int, durable: int, shown: int, heard: int, untold: List[int],
    // One who stepped in for the group that waits has panicked.
    panicked: bool
  }
  var s: Store

  pure val Threads = Set(0, 1, 2)
  pure val Idle = { phase: "away", number: 0, lastInLine: 0, before: Set(),
    restsOn: 0, ended: false, awake: false }

  action init = s' = {
    threads: Threads.mapBy(i => Idle), line: Empty, lastRefused: 0, at: "",
    newest: 0, durable: 0, shown: 0, heard: 0, untold: [], panicked: false
  }

  pure def isFirst(q: Store, i: int): bool =
    q.line.saves.length() > 0 and q.line.saves[0] == q.threads.get(i).number
  pure def groupWaits(q: Store): bool = q.newest > q.durable

  // Only the order of the numbers in the line counts. They are made small again after each step, or
  // threads that come for ever would never bring back a state that was there before.
  pure def renumbered(q: Store): Store = {
    val live = Threads.map(i => q.threads.get(i).number)
      .union(Threads.map(i => q.threads.get(i).lastInLine)).union(Set(q.line.next)).exclude(Set(0))
    val used = live.union(Set(q.line.groupCloser, q.line.steppedIn, q.lastRefused)
      .filter(n => live.exists(k => k <= n)))
    def rank(n: int): int = used.filter(k => k <= n).size()
    { ...q, lastRefused: rank(q.lastRefused),
      line: { next: rank(q.line.next), saves: q.line.saves.foldl([], (l, n) => l.append(rank(n))),
        jobs: q.line.jobs, job: rank(q.line.job), groupCloser: rank(q.line.groupCloser), steppedIn: rank(q.line.steppedIn) },
      threads: Threads.mapBy(i => { ...q.threads.get(i),
        number: rank(q.threads.get(i).number), lastInLine: rank(q.threads.get(i).lastInLine) }) }
  }

  pure def allWoken(q: Store): Store = { ...q, threads: Threads.mapBy(i =>
    { ...q.threads.get(i), awake: q.threads.get(i).phase == "waits" }) }

  // commit/lock.rs: leave, leave_line
  // The next job, if one waits, comes to the line. Those who wait for the disk are woken where one of
  // them is to step in, or has its turn.
  pure def left(q: Store, i: int): Store = {
    val line = leave(q.line, q.threads.get(i).number)
    val out = { ...q, at: if (isFirst(q, i)) "" else q.at, line: line,
      threads: Threads.mapBy(k => {
        val t = q.threads.get(k)
        val before = t.before.exclude(Set(i))
        if (k == i) { ...t, number: 0, before: before }
        else if (t.phase == "job" and line.jobs.select(n => n == k).length() == 0)
          { ...t, phase: "line", number: line.job, before: before }
        else { ...t, before: before }
      }) }
    if (closerHasLeft(line) or line.saves[0] == line.steppedIn) allWoken(out) else out
  }

  // It has its answer, which rests on this commit, and holds no place in the line any more.
  pure def answered(q: Store, i: int, restsOn: int): Store = {
    val out = if (q.threads.get(i).number > 0) left(q, i) else q
    { ...out, threads: out.threads.set(i, { ...Idle, restsOn: restsOn }) }
  }

  // commit/group.rs: make_visible
  // All that waited is on the disk with this commit, and reads begin from it. Next it is told.
  pure def saved(q: Store, goesTo: str): Store =
    { ...q, durable: q.newest, shown: q.newest, at: goesTo }

  // commit/lock.rs: acquire
  // A write or a background job comes. A job waits while another one stands in the line.
  action come(i: int): bool = all {
    s.threads.get(i).phase == "away",
    nondet job = Set(true, false).oneOf()
    val line = if (job) jobComes(s.line, i) else join(s.line)
    val comer = if (line.next == s.line.next) { ...Idle, phase: "job" }
      else { ...Idle, phase: "line", number: line.next }
    s' = renumbered({ ...s, line: line, threads: s.threads.set(i, comer) })
  }

  // commit/group.rs: share_wait_with
  // The thread has the lock. Work that is saved with nobody else first saves the group.
  action begin(i: int): bool = all {
    isFirst(s, i), s.at == "", s.threads.get(i).phase == "line",
    nondet alone = Set(true, false).oneOf()
    s' = { ...s, at: if (not(alone)) "work" else if (groupWaits(s)) "saveGroup" else "workAlone" }
  }

  // commit/group.rs: save_group
  // The disk takes the group or refuses it. Refused, work that needs the group saved ends here and
  // lets go of the lock. One who stepped in notes it as it leaves the line, and looks again.
  action saveGroup(i: int): bool = all {
    isFirst(s, i), s.at == "saveGroup",
    nondet room = Set(true, false).oneOf()
    s' = renumbered(
      if (room) saved(s, "tellGroup")
      else if (s.threads.get(i).phase == "line") answered(s, i, 0)
      else {
        val out = left(s, i)
        { ...out, lastRefused: out.line.steppedIn,
          threads: out.threads.setBy(i, t => { ...t, awake: true }) }
      })
  }

  // commit/group.rs: try_join_group, make_visible
  // commit/save.rs: commit_to_store
  // The work is refused for a row that it saw, or it commits: within the group, or on the disk with
  // all that waited. What the disk refuses is undone and rests on nothing.
  action work(i: int): bool = {
    val begins = not(groupWaits(s))
    val line = if (begins) beginGroup(s.line) else s.line
    val joins = s.at == "work" and somebodyBehind(s.line) and mayJoinGroup(line, s.threads.get(i).number)
    val commit = s.newest + 1
    val written = { ...s, newest: commit, untold: s.untold.append(commit),
      threads: s.threads.setBy(i, t => { ...t, restsOn: commit }) }
    all {
      isFirst(s, i), s.at == "work" or s.at == "workAlone",
      nondet ends = Set("refused", "commits", "no room").oneOf()
      s' = renumbered(
        if (ends == "refused")
          { ...s, at: "leave", threads: s.threads.setBy(i, t => { ...t, restsOn: s.newest }) }
        else if (ends == "no room") answered(s, i, 0)
        else if (joins) { ...written, at: "leave", line: line }
        else saved(written, "tell"))
    }
  }

  // commit/group.rs: make_visible
  // Sinks and subscribers hear of one commit after the other. After the last, those who wait for the
  // disk go on. With all of it on the disk and told, the numbers of the commits begin again.
  action tell(i: int): bool = {
    val told = { ...s, heard: s.untold[0], untold: s.untold.tail() }
    val settled = { ...told, newest: 0, durable: 0, shown: 0, heard: 0,
      panicked: false, threads: Threads.mapBy(k => { ...s.threads.get(k), restsOn: 0,
        ended: s.threads.get(k).phase == "waits", awake: s.threads.get(k).phase == "waits" }) }
    all {
      isFirst(s, i), s.at == "tell" or s.at == "tellGroup",
      s' = renumbered(
        if (s.untold.length() > 1) told
        else if (s.threads.get(i).phase == "waits") answered(settled, i, 0)
        else { ...settled, at: if (s.at == "tell") "leave" else "workAlone" })
    }
  }

  // commit/lock.rs: wait_for_disk, refusal_once_saved, ensure_group_saved
  // It lets go of the lock. While anything waits for the disk, so does it.
  action letGo(i: int): bool = {
    val mine = s.threads.get(i)
    val out = left(s, i)
    val waiting = { ...mine, phase: "waits", number: 0, lastInLine: out.line.next,
      before: Threads.filter(k => out.threads.get(k).number > 0), awake: true }
    all {
      isFirst(s, i), s.at == "leave",
      s' = renumbered(
        if (groupWaits(s)) { ...out, threads: out.threads.set(i, waiting) }
        else answered(s, i, mine.restsOn))
    }
  }

  // commit/lock.rs: ensure_group_saved
  // Whether one who waits hears that its group is not saved.
  def hearsNo(i: int): bool = s.threads.get(i).phase == "waits" and not(s.threads.get(i).ended)
    and s.lastRefused >= s.threads.get(i).lastInLine

  // commit/lock.rs: ensure_group_saved
  // One who waits was woken and looks: it is saved, or it is not, or it is the one to step in.
  action look(i: int): bool = {
    val mine = s.threads.get(i)
    val stands = if (closerHasLeft(s.line)) {
      val line = stepIn(s.line)
      { ...s, line: line, threads: s.threads.setBy(i, t => { ...t, number: line.next }) }
    } else s
    all {
      mine.phase == "waits", mine.awake, not(isFirst(s, i) and s.at != ""),
      s' = renumbered(
        if (mine.ended) answered(s, i, mine.restsOn)
        else if (hearsNo(i)) answered(s, i, 0)
        else if (isFirst(stands, i)) { ...stands, at: "saveGroup" }
        else { ...stands, threads: stands.threads.setBy(i, t => { ...t, awake: false }) })
    }
  }

  // commit/lock.rs: drop
  // Code panics under the lock. The thread leaves the line and waits for nothing; a commit that it
  // left to the group stays there. One who stepped in runs only our own code: one panic for each group.
  action panic(i: int): bool = {
    val steppedIn = s.threads.get(i).phase == "waits"
    all {
      isFirst(s, i), Set("saveGroup", "work", "workAlone", "leave").contains(s.at),
      not(steppedIn and s.panicked),
      s' = renumbered({ ...answered(s, i, 0), panicked: s.panicked or steppedIn })
    }
  }

  action goOn(i: int): bool = any { begin(i), saveGroup(i), work(i), tell(i), letGo(i), look(i) }
  action thread(i: int): bool = any { come(i), goOn(i), panic(i) }
  action step = any { thread(0), thread(1), thread(2) }

  // ---- what must hold ----

  val waiting = Threads.filter(i => s.threads.get(i).phase == "waits")
  val away = Threads.filter(i => s.threads.get(i).phase == "away")

  val answersRestOnTheDisk = away.forall(i => s.threads.get(i).restsOn <= s.durable)
  val whoHasItsAnswerFindsItTold = away.forall(i => s.threads.get(i).restsOn <= s.heard)
  val readsAndSinksFollowTheDisk = s.shown <= s.durable and s.heard <= s.shown
  val sinksHearInTheOrderOfTheCommits = s.untold.indices().forall(k => s.untold[k] == s.heard + k + 1)
  val oneStepsInForAGroup = waiting.filter(i => s.threads.get(i).number > 0).size() <= 1
  // By then, whoever stood in the line when it let go of the lock has had a turn.
  val nobodyHearsNoTooEarly =
    waiting.filter(i => hearsNo(i)).forall(i => s.threads.get(i).before == Set())

  // Small numbers give the same answers, here where a group has just begun.
  val smallNumbersAnswerTheSame = {
    val q = { ...s, line: beginGroup(s.line) }
    val small = renumbered(q)
    closerHasLeft(small.line) == closerHasLeft(q.line) and Threads.forall(i =>
      mayJoinGroup(small.line, small.threads.get(i).number) == mayJoinGroup(q.line, q.threads.get(i).number))
  }

  // Each thread goes on in the end. None has to come, and the disk may refuse for ever.
  temporal fairThreads = weakFair(goOn(0), s) and weakFair(goOn(1), s) and weakFair(goOn(2), s)
  temporal isAnswered(i: int): bool = always(eventually(s.threads.get(i).phase == "away"))
  temporal everybodyIsAnswered = fairThreads.implies(isAnswered(0) and isAnswered(1) and isAnswered(2))
}
