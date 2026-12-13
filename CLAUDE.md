# CLAUDE.md

How Windlet is built and shipped is [`Windlet.Api/SDLC.md`](https://git.dotquant.io/amarcode-studios/Windlet.Api/src/branch/main/SDLC.md), the one lifecycle of the
Windlet repositories, with the local testbed `Windlet.Api/TESTBED.md` and the kinds of component in
`Windlet.Api/ARCHITECTURE.md`; this repository's own rules are
[`.github/instructions/general.instructions.md`](.github/instructions/general.instructions.md). Read them before changing anything, and keep them the current
rule when a change moves the process. What the component is and how to run it is [`README.md`](README.md). In short:

- Every change is made on `main`, one commit per piece of work, the subject one plain sentence saying what changed and
  why, with no type prefix; the one prefix is `Review:` on a commit that answers the review. Commits end with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. No branch, no pull request. Open work is an issue in Windlet.Ui on git.dotquant.io (worked with
  `python C:/code/deploy-local/forgejo_issue.py --repo Windlet.Ui`, Windlet.Api/SDLC.md section 1), never a plan file or a `TODO`.
- Three gates before every push, in this order: `scripts/gate.sh` must end in `GATE GREEN`; the testbed's lanes; then the
  review, `/windlet-review`, every finding fixed on `main` with a test or set aside with its reason.
- It is a processing component: it records memories and nothing else. No clock, no model call, no search, no read model.
- Events stay readable by the C# Synchroniser: PascalCase JSON and an `EventClrTypeName`, written with `evento-kurrent`.
- Content is never logged, and a refusal names the field, never its value.
