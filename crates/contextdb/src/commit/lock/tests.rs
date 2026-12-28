//! What a model says of the line holds for `Queue`: the kept steps of the model are taken here.

use super::*;
use std::sync::Condvar;

/// A step of models/group_commit/line.qnt: the call, the number that it gave out or that left, and
/// then the line and its answers.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
    call: String,
    number: u64,
    queue: Line,
    behind: bool,
    closer_left: bool,
    may_join: Vec<u64>,
}

/// `Queue` as the model has it, with 0 for no job. Each job that waits has a number of its own.
#[derive(serde::Deserialize, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Line {
    next: u64,
    saves: Vec<u64>,
    jobs: Vec<u64>,
    job: u64,
    group_closer: u64,
    stepped_in: u64,
}

#[test]
fn the_line_takes_the_steps_of_its_model() {
    let mut line = Queue::default();
    let mut jobs = Vec::<(u64, Arc<Condvar>)>::new();
    let mut before = Line::default();
    let mut reached = std::collections::BTreeMap::<&str, u32>::new();
    let steps = include_str!("../../../../../models/group_commit/line_steps.txt");
    for (at, step) in steps.lines().enumerate().skip(1) {
        let step: Step = serde_json::from_str(step).unwrap();
        let number = step.number;
        match step.call.as_str() {
            "" => {}
            "join" => assert_eq!(line.join(), number),
            "step_in" => assert_eq!(line.step_in(), number),
            "begin_group" => line.begin_group(),
            "leave" => line.leave(number),
            // Whether a job waits is chosen in `Lock::acquire`, and here by the model.
            "job" if step.queue.jobs.contains(&number) => {
                jobs.push((number, Arc::default()));
                line.jobs.push_back(jobs[jobs.len() - 1].1.clone());
            }
            "job" => line.job = Some(line.join()),
            other => panic!("the model makes a call that this test does not know: {other}"),
        }
        let its_number = |wake| jobs.iter().find(|job| Arc::ptr_eq(&job.1, wake)).unwrap().0;
        // Without `..`, so that a new field does not compile before it is compared here or named.
        let Queue {
            next,
            saves,
            jobs: waiting,
            job,
            group_closer,
            stepped_in,
            disk_waits_ended,
            last_refused,
        } = &line;
        let now = Line {
            next: *next,
            saves: saves.iter().copied().collect(),
            jobs: waiting.iter().map(its_number).collect(),
            job: job.unwrap_or(0),
            group_closer: *group_closer,
            stepped_in: *stepped_in,
        };
        let place = format!(
            "line {} of the steps, {} {number}, after {before:?}",
            at + 1,
            step.call
        );
        assert_eq!(now, step.queue, "{place}");
        assert_eq!(
            line.somebody_behind(),
            step.behind,
            "somebody_behind: {place}"
        );
        assert_eq!(
            line.closer_has_left(),
            step.closer_left,
            "closer_has_left: {place}"
        );
        let may_join = now
            .saves
            .iter()
            .copied()
            .filter(|&n| line.may_join_group(n));
        assert_eq!(
            may_join.collect::<Vec<_>>(),
            step.may_join,
            "may_join_group: {place}"
        );
        // The model has none of these two, and no call here changes them.
        assert_eq!((*disk_waits_ended, *last_refused), (0, 0), "{place}");

        let steps_in = step.call == "step_in";
        let inner =
            before.saves.len() > 2 && before.saves[1..before.saves.len() - 1].contains(&number);
        let follows = now.jobs.len() < before.jobs.len();
        for (case, is_here) in [
            ("a job follows the one that leaves", follows),
            (
                "a job follows while another still waits",
                follows && !now.jobs.is_empty(),
            ),
            ("one leaves from the middle", step.call == "leave" && inner),
            (
                "one steps in while others stand",
                steps_in && !before.saves.is_empty(),
            ),
            (
                "one steps in after another",
                steps_in && before.stepped_in > 0,
            ),
            ("one may join", !step.may_join.is_empty()),
            ("one may not join", step.may_join.len() < now.saves.len()),
        ] {
            *reached.entry(case).or_default() += u32::from(is_here);
        }
        before = now;
    }
    assert!(
        reached.values().all(|&count| count > 0),
        "the kept steps miss a case: {reached:?}"
    );
}
