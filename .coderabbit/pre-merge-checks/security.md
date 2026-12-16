---
id: security
name: Security and untrusted input
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "5. Security and untrusted input" in REVIEW.md at the repository root. It
explains what matters here and why. Its questions are starting points, not a
complete list: use your own judgment about what else could go wrong.

Look at every path where errors, credentials or user content can escape, and
every place where outside input reaches a query, path, URL or resource bound.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, the input or scenario, and the
wrong outcome, then suggest a fix. List Minor findings, and problems that
already existed and that the change leaves as they were, as notes; they do not
fail this check.

Pass when you find no such problem. Say briefly what you examined.
