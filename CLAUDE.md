# alembic

`docs/` is the reference for how alembic behaves and `docs/development.md` for
the workspace, its tests, ci and releases. this file holds what a change has to
respect that those pages do not say.

## scope

make the change that was asked and no other: no refactor, rename or cleanup of
code the task does not touch. when the task is ambiguous, or would need one of
these, ask before doing it:

- a new dependency in a `Cargo.toml`
- a changed or removed public item in a published crate
- `unsafe`, for any reason
- a destructive command

## code

- follow the error handling of the crate you are in, and prefer an explicit
  error type over `Box<dyn Error>` in library code. `?` propagates; an error is
  not dropped with `let _ =` without a comment saying why.
- no `unwrap()` or `expect()` in library code. tests and examples may.
- match exhaustively, without a `_ =>` arm, so a new variant has to be sorted
  where it matters.
- a clippy lint is fixed, or allowed with the reason beside it.
- a function, not a macro, where a function does it.

## tests

write the failing test first where that is feasible, and see it fail. a test
covers one behaviour, error paths as well as the one that works, and returns a
`Result` in preference to `#[should_panic]`. `docs/development.md` says at which
level a behaviour is tested, so that changing it means editing one test.

## checks

```
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

these three are the loop while working. a change is not done until
`scripts/ci.sh` passes. a check that fails is fixed, not reported around.

## changelog

`CHANGELOG.md` is read by users of the cli and of the published crates' public
api. an entry is one line: the subject, what changed, and the issue if there
is one. the mechanism, what the old code did, the worked example and what to
do about it go in the pr description.

a pr never edits `CHANGELOG.md`. it adds its entry as its own file,
`changelog.d/<issue or change>.md`, holding that one bullet line, so two prs
never conflict over it. `scripts/changelog.sh release <version>` moves the
fragments into `CHANGELOG.md` at release.

what someone running the cli notices, what changes in a file it reads, or
what changes in a published crate's public api earns an entry. a test,
refactor, cleanup or perf change gets none, however much code it moves; the
pr description carries that work instead. nothing here settles whether a
dependency bump earns one.

mark `**breaking**` when a command someone runs, or a file someone wrote,
now behaves differently, and when a public rust item changes or goes away:
the engine crates are on crates.io with callers outside this workspace, so a
changed public signature breaks them. a new public item is not breaking.

## prose

`//` comments, `///` blocks, clap help and the pages under `docs/` match the
density of the file they are in. the bar is the blocks already around yours,
not the diff you just wrote: a `///` block is one or two lines unless it is
load-bearing, and the paragraph goes on the reference page.

say what holds now, not what the old code did or which bug this closes. that,
and why the alternative was rejected, goes where the changelog section already
sends it: the pr description.

## report

a response that reports finished work opens with one sentence saying what was
done and whether it is done. a part that is not done is said there, not further
down. after that, in this order and without fixed headings:

- what changed, by behaviour, with the paths that matter
- what was run and what it printed, and what was not run
- what was decided without being asked and what is left open, at most 3 bullets

a question, a status update or a review is answered directly and does not take
this shape.
