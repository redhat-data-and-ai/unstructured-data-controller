---
id: solves-the-problem
name: Solves the stated problem
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "1. Does it solve the problem" in REVIEW.md at the repository root. It
explains what matters here and why. Its questions are starting points, not a
complete list: use your own judgment about what else could go wrong.

The built-in linked issue assessment covers whether the change matches its
issue. Focus on whether the logic holds for every input shape the API and
validation accept, not only the example the author tried.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, the input or scenario, and the
wrong outcome, then suggest a fix. List Minor findings, and problems that
already existed and that the change leaves as they were, as notes; they do not
fail this check.

Pass when you find no such problem. Say briefly what you examined.
