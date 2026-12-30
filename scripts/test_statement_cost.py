"""Does scripts/statement-cost.sh compare with the right commit, and refuse a rise over 2%?
Run with python3 scripts/test_statement_cost.py (requires PyYAML, Git and jq).

Run the comparison in disposable repositories. Supply fixed Cachegrind
summaries so even a change of one instruction has a predictable verdict.
"""

import os
from pathlib import Path
import runpy
import shutil
import subprocess
import tempfile
from types import SimpleNamespace
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[1]
CI = runpy.run_path(str(ROOT / "scripts/ci-local.py"))
WORKFLOW = yaml.load((ROOT / ".github/workflows/ci.yml").read_text(), Loader=yaml.BaseLoader)
JOB = WORKFLOW["jobs"]["instruction-count"]
STEP = next(step for step in JOB["steps"] if "BASE_SHA" in step.get("env", {}))
SCRIPT = (ROOT / "scripts/statement-cost.sh").read_text()
MEASURE = "crates/contextdb/benches/instruction_count/statement_cost.rs"

GH = r"""#!/bin/bash
test "$PASSED" != unavailable || exit 1
[[ $1 == run && $2 == list ]] || exit 2
for option in "--workflow ci.yml" "--branch v2" "--status success" "--event push"; do
    [[ " $* " == *" $option "* ]] || exit 2
done
test -z "$PASSED" || printf '%s\n' "$PASSED"
"""

COUNTER = r"""
cargo() {
    local name=statement_cost
    [[ " $* " != *" --example measure "* ]] || name=measure
    printf '{"reason":"compiler-artifact","target":{"name":"%s"},"executable":"/bin/true"}\n' "$name"
}
valgrind() {
    local output=${3#*=} cost=10000 extra=0
    local count=${!#} which=$5
    [[ $5 != statements ]] || which=$6
    if [[ $4 == */measure-head && $which == "$WORKLOAD" ]]; then
        cost=$HEAD_COST
        if [[ $count == 200 ]]; then extra=$EXTRA; fi
    fi
    printf 'summary: %d\n' "$((3000 + cost * count + extra))" > "$output"
}
"""


class StatementCost(unittest.TestCase):
    def git(self, *args):
        named = ("-c", "user.name=Test", "-c", "user.email=test@example.org")
        return subprocess.check_output(["git", *named, *args], cwd=self.repo, text=True).strip()

    def commit(self, message):
        self.git("commit", "-qm", message, "--allow-empty")
        return self.git("rev-parse", "HEAD")

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.repo = Path(folder.name) / "checkout"
        self.repo.mkdir()
        gh = self.repo.parent / "gh"
        gh.write_text(GH)
        gh.chmod(0o755)
        self.git("init", "-q", "-b", "dev")
        self.git("config", "core.hooksPath", "/dev/null")
        (self.repo / MEASURE).parent.mkdir(parents=True)
        shutil.copy(ROOT / MEASURE, self.repo / MEASURE)
        self.git("add", MEASURE)
        self.fork = self.commit("common ancestor")
        self.dev = self.commit("dev advanced")
        self.git("update-ref", "refs/remotes/origin/dev", self.dev)
        self.git("checkout", "-qb", "v2", self.fork)
        self.green = self.commit("passed CI")
        self.before = self.commit("previous push")
        self.commit("current push")

    def compare(self, before=None, base="", workload="kept_count", cost=10300, extra=0, expected=1,
                passed=(), local=None):
        event = {"pull_request": {"base": {"sha": base}}} if base else {
            "before": self.before if before is None else before
        }
        context = {"github": {"event_name": "pull_request" if base else "push", "event": event,
                              "ref_name": "v2", "token": "test"}}
        inputs = CI["interp"](STEP["env"], context)
        env = dict(local or {"PATH": os.environ["PATH"]}, RUNNER_TEMP=str(self.repo.parent),
                   GITHUB_REF_NAME="v2", PASSED="\n".join(passed), WORKLOAD=workload,
                   HEAD_COST=str(cost), EXTRA=str(extra), **{k: CI["to_str"](v) for k, v in inputs.items()})
        env["PATH"] = str(self.repo.parent) + os.pathsep + env["PATH"]
        result = subprocess.run(["bash", "--norc", "-eo", "pipefail", "-c", COUNTER + SCRIPT],
                                env=env, cwd=self.repo, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.assertEqual(result.returncode, expected, result.stdout)
        return result.stdout

    def test_a_failed_push_cannot_hide_a_slowdown_on_the_next_push(self):
        log = self.compare(passed=(self.git("rev-parse", "HEAD"), self.dev, self.green, self.fork))
        self.assertIn("base uses its own measurement program at " + self.green, log)
        self.assertIn("kept_count: 10300 instructions per statement against 10000", log)

    def test_unavailable_run_history_refuses_the_push(self):
        log = self.compare(passed=("unavailable",), cost=10000)
        self.assertNotIn("instructions per statement against", log)

    def test_only_an_explicit_local_head_base_can_measure_noise(self):
        temp = self.repo.parent
        args = SimpleNamespace(tree=self.repo, work=temp, tmp=temp, out=None, base="HEAD",
                               launcher=None, only=None, path_prepend=[],
                               workflow=ROOT / ".github/workflows/ci.yml")
        run = CI["LocalRun"](args)
        run.cpu_shim = ""
        box = SimpleNamespace(path=[], runner_temp=temp / "runner", tmp=temp, ws=self.repo,
                              jobid="instruction-count", ctx={"github": {"event": {}}})
        log = self.compare(base=run.base, local=run.base_env(box), cost=10000, expected=0)
        self.assertIn("kept_count: 10000 instructions per statement against 10000", log)

    def test_a_hosted_pull_request_cannot_compare_with_itself(self):
        self.assertIn("nothing to compare with", self.compare(base=self.git("rev-parse", "HEAD")))

    def older_program(self, source):
        path = self.repo / MEASURE
        if source:
            path.write_text(source)
        else:
            path.unlink()
        self.git("add", MEASURE)
        old = self.commit("older release")
        shutil.copy(ROOT / MEASURE, path)
        self.git("add", MEASURE)
        self.commit("add measurements")
        return old

    def test_a_new_workload_is_named_and_skipped(self):
        old = self.older_program((ROOT / MEASURE).read_text().replace(' | "event_delivered"', ''))
        log = self.compare(before=old, workload="event_delivered", expected=0)
        self.assertIn("Not compared, because the base does not measure them:\nevent_delivered\n", log)
        self.assertRegex(log, r"event_delivered: .*no base figure")
        self.assertIn("insert_one: 10000 instructions per statement against 10000", log)

    def test_a_missing_program_explains_the_absence_of_comparisons(self):
        log = self.compare(before=self.older_program(None), expected=0)
        self.assertIn("base has no measurement program", log)
        self.assertRegex(log, r"kept_count: .*no base figure")

    def test_a_base_from_before_the_move_to_benches_is_still_compared(self):
        old, new = self.repo / "crates/contextdb/examples/measure.rs", self.repo / MEASURE
        old.parent.mkdir(parents=True)
        self.git("mv", MEASURE, str(old))
        base = self.commit("the program under its old name")
        new.parent.mkdir(parents=True, exist_ok=True)
        self.git("mv", str(old), MEASURE)
        self.commit("the program under its new name")
        self.assertIn("kept_count: 10300 instructions per statement against 10000", self.compare(before=base))

    def test_pushes_of_one_commit_to_two_branches_run_separately(self):
        def group(branch, sha):
            github = {"event_name": "push", "ref": "refs/heads/" + branch,
                      "ref_name": branch, "sha": sha}
            return CI["interp"](WORKFLOW["concurrency"]["group"], {"github": github})

        self.assertNotEqual(group("dev", self.green), group("v2", self.green))
        self.assertNotEqual(group("dev", self.green), group("dev", self.before))

    def test_push_refuses_a_rise_since_the_previous_tip(self):
        log = self.compare()
        self.assertIn(self.before, log)
        self.assertIn("kept_count: 10300 instructions per statement against 10000", log)

    def test_rewritten_push_fetches_the_displaced_tip(self):
        remote = self.repo.parent / "origin"
        self.git("clone", "-q", "--bare", ".", str(remote))
        old = self.git("--git-dir", str(remote), "commit-tree", "HEAD^{tree}",
                       "-p", self.fork, "-m", "displaced tip")
        self.git("remote", "add", "origin", str(remote))
        log = self.compare(before=old, passed=(self.dev,))
        self.assertIn("base uses its own measurement program at " + old, log)
        self.assertIn("kept_count: 10300", log)

    def test_new_branch_uses_the_fork_from_dev(self):
        self.assertIn("base uses its own measurement program at " + self.fork,
                      self.compare(before="0" * 40))

    def test_unavailable_tip_uses_the_fork_from_dev(self):
        self.assertIn("base uses its own measurement program at " + self.fork,
                      self.compare(before="1" * 40))

    def test_pull_request_uses_the_merge_base(self):
        self.assertIn("base uses its own measurement program at " + self.fork,
                      self.compare(base=self.dev, before=""))

    def test_self_comparison_fails_with_an_explanation(self):
        self.assertIn("nothing to compare with", self.compare(before=self.git("rev-parse", "HEAD")))

    def test_cost_in_an_earlier_commit_of_the_push_accepts_the_measured_rise(self):
        self.commit("keep more detail\n\ncost: kept_count +3.0% extra detail")
        self.commit("documentation")
        self.assertIn("kept_count: 10300", self.compare(expected=0))

    def test_cost_one_point_below_the_rise_is_accepted(self):
        self.commit("cost: kept_count +3.3% extra detail")
        self.assertIn("kept_count: 10430", self.compare(cost=10430, expected=0))

    def test_cost_one_point_above_the_rise_is_accepted(self):
        self.commit("cost: kept_count +5.3% extra detail")
        self.assertIn("kept_count: 10430", self.compare(cost=10430, expected=0))

    def test_cost_more_than_one_point_below_the_rise_is_refused(self):
        self.commit("cost: kept_count +3.2% extra detail")
        self.assertIn("kept_count: 10430", self.compare(cost=10430))

    def test_cost_more_than_one_point_above_the_rise_is_refused(self):
        self.commit("cost: kept_count +5.4% extra detail")
        self.assertIn("kept_count: 10430", self.compare(cost=10430))

    def test_cost_requires_the_literal_decimal_point(self):
        self.commit("cost: kept_count +310% extra detail")
        self.assertIn("kept_count: 10300", self.compare())

    def test_one_extra_instruction_across_the_batch_exceeds_two_percent(self):
        self.assertIn("kept_count:", self.compare(cost=10200, extra=1))

    def test_exactly_two_percent_passes(self):
        self.assertIn("kept_count: 10200", self.compare(cost=10200, expected=0))

    def test_insert_one_regression_fails(self):
        self.assertIn("insert_one: 10300", self.compare(workload="insert_one"))

    def test_event_delivered_regression_fails(self):
        self.assertIn("event_delivered: 10300", self.compare(workload="event_delivered"))

    def test_unchanged_workloads_pass(self):
        log = self.compare(cost=10000, expected=0)
        for name in ("insert_one", "event_delivered"):
            self.assertIn(name + ": 10000 instructions per statement against 10000", log)


if __name__ == "__main__":
    unittest.main()
