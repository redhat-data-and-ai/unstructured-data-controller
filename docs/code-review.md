# Code review setup

Every pull request in this repository is reviewed against one set of guidance,
[REVIEW.md](../REVIEW.md). [CodeRabbit](https://docs.coderabbit.ai) applies it
automatically on the pull request, and contributors can apply the same guidance
on their own machine with [Claude Code](https://code.claude.com/docs/en/code-review-local)
before they push. Neither tool keeps its own copy of the rules.

## Where things live

```text
REVIEW.md                          What a review looks for, and why. The single source.
.claude/
  CLAUDE.md                        How we write code: conventions, principles, commands.
  rules/*.md                       Detailed conventions for API types, controllers and tests.
.coderabbit.yaml                   CodeRabbit settings: tools, filters, built-in checks.
.coderabbit/pre-merge-checks/*.md  CodeRabbit checks. Each one points at REVIEW.md sections.
.golangci.yml, .yamllint,
.pre-commit-config.yaml,
.github/workflows/                 Everything a tool can enforce mechanically.
.github/CODEOWNERS                 Maintainers approve changes to all of the above.
```

The split is deliberate:

- **Conventions** (how to write code) live in `.claude/`. Claude Code loads them
  into every session, and CodeRabbit reads them as code guidelines.
- **Review guidance** (what to look for in a change) lives in `REVIEW.md`. Both
  tools read it.
- **Anything a tool can check** stays in linters and CI, where it is cheap and
  deterministic. `REVIEW.md` tells reviewers to leave those findings to the tools.

## On a pull request

CodeRabbit reviews each pull request automatically and posts:

- a summary comment, with possibly related pull requests and an assessment of how
  well the change addresses any linked issue;
- inline comments, informed by `REVIEW.md` and the conventions in `.claude/`;
- one GitHub check run per file in `.coderabbit/pre-merge-checks/`, listed as
  `CodeRabbit / ...`. A check whose `paths` match no changed file reports
  *skipped*.

All checks start in `warning` mode, so none of them blocks a merge:

| Result | Shows on GitHub as |
| - | - |
| Passed | success |
| Failed | neutral |
| Could not complete, or inconclusive | action required |

Read the failed and inconclusive ones before approving. A failure stays until a
later run re-assesses it, and these checks cannot be dismissed with Ignore.

## Locally, before you push

Claude Code's built-in `/code-review` follows `REVIEW.md` and the conventions in
`.claude/`. In a Claude Code session on your branch:

```text
/code-review high --include-nits --include-pre-existing --max-findings all
```

- `high` widens coverage. `--include-nits` shows convention breaks and
  `--include-pre-existing` shows inherited bugs; some models hide both by default.
  `--max-findings all` lifts the cap on how many findings are shown.
- The effort level and `--max-findings` carry over to later runs until you pass a
  new level or `--max-findings default`.
- This needs Claude Code v2.1.339 or later. Older versions ignore `REVIEW.md` or
  the flags.
- To review an open pull request instead of your branch, pass its number:
  `/code-review high 123`.
- `/verify` runs `make lint` and `make test`.

`/code-review` reads `REVIEW.md` from your `origin` remote's default branch as of
your last fetch, and compares your branch against it. If `origin` is a fork, keep
its default branch in sync with this repository and run `git fetch origin` first,
or the review uses stale guidance.

## Changing how we review

Edit `REVIEW.md`. Both tools pick up the change once it is merged.

Keep it guidance, not a rulebook. Reviewers, human and AI, keep getting better,
and a fixed checklist caps them at what we thought of when we wrote it. Write each
angle as:

1. what we care about and why it matters here;
2. a few questions that have surfaced real problems before;
3. links to the conventions it relies on, rather than copies of them.

When review keeps catching the same problem, add a question to the relevant angle.
When a tool can catch it instead, add it to the tool and to the "Leave to the
tools" list.

### Adding or changing a CodeRabbit check

A check is a Markdown file in `.coderabbit/pre-merge-checks/`: YAML front matter,
then a short body that points at the `REVIEW.md` sections it applies and says
what makes it fail. Copy an existing check. Only these front matter fields are
allowed: `id`, `name`, `paths`, `exclude`, `enabled`, `mode`, `report`. See
CodeRabbit's [check document reference](https://docs.coderabbit.ai/configuration/documents.md).

- One invalid document (unknown field, duplicate `id`, empty body, body over
  10,000 characters, bad glob) stops CodeRabbit's review for every pull request,
  and a CodeRabbit check run reports the error. After changing a check, confirm on
  the next pull request that its `CodeRabbit / ...` check run appears.
- A check's identity comes from its `id` and the directory it lives in. Changing
  either creates a new check.
- Built-in and custom checks share a per-review allowance, and it is full: the
  built-in linked issue assessment plus the nine custom checks. The built-in
  `title` and `description` checks are off to make room. To add a check, merge or
  remove one. Sections 14 (Efficiency) and 17 (Operability) of `REVIEW.md` are
  covered by inline review only.
- Pull requests from forks use the target branch's `.coderabbit/` directory, so a
  fork cannot change the check definitions. The `REVIEW.md` text those checks read
  may still come from the pull request, so treat check results on a pull request
  that edits `REVIEW.md` with care.

### Making a check blocking

1. Let it run in `warning` mode until it fails only on real problems and is
   rarely inconclusive.
2. Test it on a pull request whose files match its `paths`, one whose files do
   not, and one that CodeRabbit skips under `.coderabbit.yaml` (a draft, a title
   with `wip`, or a change to filtered files only). A skipped review posts no check
   run, so a required check would wait forever on such a pull request. Drafts and
   `wip` titles get the check once the pull request is ready and reviewed, or after
   a maintainer comments `@coderabbitai review`. A change to filtered files only
   never gets it, so either keep that check optional or give maintainers a ruleset
   bypass for those pull requests.
3. Set `mode: error`. A failure then shows as *failure* rather than *neutral*.
4. Add the check as a required status check on the protected branches, copying
   the exact name GitHub shows after a run. The CodeRabbit GitHub App needs the
   Checks: Read and write permission, or the result only appears in the summary
   comment and cannot satisfy a required check.

## Protecting the guidance

CodeRabbit may read guideline files such as `REVIEW.md` from the pull request's own
branch, so a pull request could soften the guidance it is reviewed against.
`.github/CODEOWNERS` puts `REVIEW.md`, `.claude/`, the CodeRabbit configuration,
the `Makefile` and the lint and CI configuration under maintainer review, so such a
change cannot merge unnoticed.
