# shellcheck shell=bash
# The checks of line.qnt and group_commit.qnt. ../check.sh reads this list.
kept line.qnt steps line_steps.txt 200

file=group_commit.qnt
always() { holds $file group_commit invariant "$1"; }
broken() { breaks $file group_commit "$@"; }
answered=everybodyIsAnswered
holds $file group_commit temporal $answered
always oneStepsInForAGroup
always nobodyHearsNoTooEarly
always answersRestOnTheDisk
always whoHasItsAnswerFindsItTold
always readsAndSinksFollowTheDisk
always sinksHearInTheOrderOfTheCommits
always smallNumbersAnswerTheSame

# Somebody steps in only when the line is empty, which it never is while others come.
broken temporal $answered 'if (closerHasLeft(s.line))' 'if (s.line.saves.length() == 0)'
# A panic leaves the line, and wakes nobody.
broken temporal $answered '{ ...answered(s, i, 0), panicked:' '{ ...answered(s, i, 0), threads: s.threads.set(i, Idle), panicked:'
# Nobody is woken for its turn, only to step in.
broken temporal $answered 'closerHasLeft(line) or line.saves[0] == line.steppedIn' 'closerHasLeft(line)'
# One whom the disk refused does not note it, and they try for as long as the disk refuses.
broken temporal $answered 'lastRefused: out.line.steppedIn,' ''
# Who steps in does not note it, so that the next one does so too.
broken invariant oneStepsInForAGroup 'stepIn(s.line)' 'join(s.line)'
# One who waits counts only those who stood before it in the line, and not those behind.
broken invariant nobodyHearsNoTooEarly 'lastInLine: out.line.next' 'lastInLine: mine.number'
# The thread hears "saved" as soon as its commit is in the group.
broken invariant answersRestOnTheDisk 'if (groupWaits(s)) { ...out' 'if (false) { ...out'
# A refusal does not wait for the row that it rests on.
broken invariant answersRestOnTheDisk '{ ...s, at: "leave", threads: s.threads.setBy(i, t => { ...t, restsOn: s.newest }) }' 'answered(s, i, s.newest)'
# Those who wait go on before the sinks have heard.
broken invariant whoHasItsAnswerFindsItTold 'at: goesTo }' 'at: goesTo, threads: q.threads.keys().mapBy(i => { ...q.threads.get(i), ended: true, awake: true }) }'
# Reads begin from a commit that is only in the group.
broken invariant readsAndSinksFollowTheDisk '{ ...written, at: "leave", line: line }' '{ ...written, at: "leave", line: line, shown: commit }'
# The commit that saves the group is told before the others.
broken invariant sinksHearInTheOrderOfTheCommits 'untold: s.untold.append(commit)' 'untold: List(commit).concat(s.untold)'
# The small numbers forget where the group ends.
broken invariant smallNumbersAnswerTheSame 'groupCloser: rank(q.line.groupCloser)' 'groupCloser: 0'
