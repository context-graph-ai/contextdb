// The line before the commit lock: `Queue` in the code, one function here for each function there.
//
// Question: does the code do the same? group_commit.qnt uses this line, so what it shows rests on it.
// The steps of one long run of `steps` are kept in line_steps.txt, and a test takes the same steps
// on the real `Queue`. Left out: waking threads, and what `Queue` only keeps for others,
// disk_waits_ended and last_refused.
module line {
  // Numbers are given out from 1; 0 stands for none.
  type Queue = {
    next: int, saves: List[int],
    // The jobs that wait for the one place of a job in the line, and the job that has it.
    jobs: List[int], job: int,
    groupCloser: int, steppedIn: int
  }
  pure val Empty = { next: 0, saves: [], jobs: [], job: 0, groupCloser: 0, steppedIn: 0 }

  // commit/lock.rs: join
  pure def join(q: Queue): Queue = { ...q, next: q.next + 1, saves: q.saves.append(q.next + 1) }

  // commit/lock.rs: somebody_behind
  pure def somebodyBehind(q: Queue): bool = q.saves.length() > 1

  // commit/lock.rs: closer_has_left
  pure def closerHasLeft(q: Queue): bool = {
    val last = if (q.groupCloser > q.steppedIn) q.groupCloser else q.steppedIn
    q.saves.length() == 0 or q.saves[0] > last
  }

  // commit/lock.rs: step_in
  pure def stepIn(q: Queue): Queue = { ...join(q), steppedIn: q.next + 1 }

  // commit/lock.rs: begin_group
  pure def beginGroup(q: Queue): Queue = { ...q, groupCloser: q.next }

  // commit/lock.rs: may_join_group
  pure def mayJoinGroup(q: Queue, number: int): bool = number < q.groupCloser

  // commit/lock.rs: leave
  // Where the job leaves, the next one that waits comes to the end of the line.
  pure def leave(q: Queue, number: int): Queue = {
    val rest = { ...q, saves: q.saves.select(n => n != number) }
    if (q.job != number) rest
    else if (q.jobs.length() == 0) { ...rest, job: 0 }
    else { ...join(rest), job: q.next + 1, jobs: q.jobs.tail() }
  }

  // commit/lock.rs: acquire
  // A job comes. This choice is made outside `Queue`, so the test does not check it.
  pure def jobComes(q: Queue, id: int): Queue =
    if (q.job == 0) { ...join(q), job: q.next + 1 } else { ...q, jobs: q.jobs.append(id) }
}

// Every call in any order, with at most five in the line and three jobs that wait for it.
module steps {
  import line.*
  // The call just made, and the number that it gave out or that left. Then the line, and what it
  // answers now.
  var call: str
  var number: int
  var queue: Queue
  var behind: bool
  var closerLeft: bool
  var mayJoin: List[int]

  action made(name: str, n: int, q: Queue): bool = all {
    call' = name,
    number' = n,
    queue' = q,
    behind' = somebodyBehind(q),
    closerLeft' = closerHasLeft(q),
    mayJoin' = q.saves.select(k => mayJoinGroup(q, k))
  }

  action init = made("", 0, Empty)
  action step = any {
    all {
      queue.saves.length() < 5,
      any {
        made("join", queue.next + 1, join(queue)),
        made("step_in", queue.next + 1, stepIn(queue)),
        // A job that waits has no number yet, so here it has one of its own.
        all {
          queue.jobs.length() < 3,
          val waits = queue.jobs.length()
          val job = if (queue.job == 0) queue.next + 1 else if (waits == 0) 1 else queue.jobs[waits - 1] + 1
          made("job", job, jobComes(queue, job))
        }
      }
    },
    made("begin_group", 0, beginGroup(queue)),
    all {
      queue.saves.length() > 0,
      nondet at = queue.saves.indices().oneOf()
      made("leave", queue.saves[at], leave(queue, queue.saves[at]))
    }
  }
}
