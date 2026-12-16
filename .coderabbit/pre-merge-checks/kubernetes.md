---
id: kubernetes
name: Controllers and API design
mode: warning
paths:
  - "api/**"
  - "internal/controller/**"
  - "config/**"
  - "cmd/**"
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "5. Controllers and Kubernetes conventions" and "6. API design" in
REVIEW.md at the repository root. They explain what matters here and why. Their
questions are starting points, not a complete list: use your own judgment about
what else could go wrong.

Judge reconcile behaviour, watches, cleanup, status handling and any CRD change.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, the input or scenario, and the
wrong outcome, then suggest a fix. List Minor findings, and problems that
already existed and that the change leaves as they were, as notes; they do not
fail this check.

Pass when you find no such problem. Say briefly what you examined.
