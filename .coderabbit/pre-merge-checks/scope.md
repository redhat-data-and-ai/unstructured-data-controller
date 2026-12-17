---
id: scope
name: One problem at a time
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "11. Scope: one problem at a time" in REVIEW.md at the repository root. It
explains what matters here and why. Its questions are starting points, not a
complete list: use your own judgment about what else could go wrong.

Judge whether the pull request solves the one problem it states, with no
unrelated changes riding along and nothing added before it is needed.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the files or hunks that are unrelated to the stated
problem or added before they are needed, and suggest splitting or removing them.
List Minor findings, and problems that already existed and that the change
leaves as they were, as notes; they do not fail this check.

Pass when you find no such problem. Say briefly what you examined.
