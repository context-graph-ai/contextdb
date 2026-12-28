# Changing or adding a model

[`README.md`](README.md) says what the models are and how to run them.

## When a model is needed

When a promise depends on the order in which two or more threads take their steps, and no test can
hold the threads at the bad moment. Who gets the next turn, who may wait for ever, and what may change between a
check and its use are such promises. A wrong answer from one thread needs a test, not a model.

## You changed code that names a model

A line such as `// Model: models/memory_limit/background_jobs.qnt` above a function means that the model
describes it. **A green check says that the model is right, not that the Rust follows it.** The one
exception is `Queue` in `commit/lock.rs`, which a test compares with `group_commit/line.qnt`. So:

1. Read the model's action for that function, and compare it with your change.
2. If the steps, their order, or what is held between them changed, change the model first and run it.
   It tells you about the design before you write the code.
3. If nothing changed that the model describes, leave the model as it is.

## A check failed

The log shows the steps that lead to the fault, one state after another. Read them against the functions
that the model names. Either the design is wrong, and the code with it, or the model no longer
says what the code does. Never change a promise or a broken copy to make a check pass.

## The kept steps differ, or the test that takes them fails

`group_commit/line.qnt` and `Queue` say the same thing twice, once for the checker and once for users. When
one of them changed, find out which of the two is right before you touch the other.

- **You changed `Queue` on purpose:** change `line.qnt` too, and run `./models/check.sh group_commit`. The
  promises have to hold with the new line.
- **You changed `line.qnt`:** the code has to change with it, or the model now describes something else.
- **Then** make the steps again with `./models/check.sh --keep group_commit`, and run
  `cargo nextest run -p contextdb --lib -E 'test(its_model)'`. Making them again without a reason hides
  the fault that they are there to show.

The test names the rare cases, such as a job that follows while another still waits. It refuses steps in
which one of these cases does not occur.

## Add a model

1. Put it in the folder of the promise it is about. Its first lines are its question and what it leaves
   out.
2. Name the functions above each action, as `// maintenance/jobs.rs: start`, with no line number, and
   add the `// Model:` line to the code. `./scripts/code-rules.sh model-links` refuses a name that is gone.
3. List its checks in `checks.sh`: each promise, and for each promise a copy with one line broken on
   purpose. A model that cannot fail shows nothing.
4. Keep it small. Use the fewest threads and the smallest numbers that still show the fault, and
   start from few situations. Each one more multiplies the time.
5. Add its row to the table in `README.md`.

All checks run on every pull request, and finish within the time limit in `models.yml`. Whoever adds a
check sees to that, and splits them over several Linux machines if needed.
