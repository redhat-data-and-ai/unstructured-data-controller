---
id: readability
name: Readability, comments and naming
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "12. Readability, flow and comments" and "13. Naming" in REVIEW.md at the
repository root. They explain what matters here and why. Their questions are
starting points, not a complete list: use your own judgment about what else
could go wrong.

Judge whether a reader can follow the changed code top to bottom, whether
comments guide them concisely where the code cannot, and whether names are
meaningful yet concise.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, say what a reader would misread or
have to jump elsewhere to understand, and suggest the rewrite, comment or
rename. List Minor findings, and problems that already existed and that the
change leaves as they were, as notes; they do not fail this check.

Pass when you find no such problem. Say briefly what you examined.
