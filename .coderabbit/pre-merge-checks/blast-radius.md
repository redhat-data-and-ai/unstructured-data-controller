---
id: blast-radius
name: Blast radius and system fit
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "4. Blast radius" and "5. Fit with the rest of the system" in REVIEW.md at
the repository root. They explain what matters here and why. Their questions are
starting points, not a complete list: use your own judgment about what else
could go wrong.

Follow any new or changed data, field, default or behaviour to its readers in
this repository, and to the contracts the change relies on outside it. Then
judge the change from the whole codebase's point of view: whether shared code is
bent to suit one feature, and whether any safeguard was weakened to ship it.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, then show the cost: the input or
scenario and the wrong outcome for the feature or caller that breaks, or the
safeguard that was weakened and what it no longer protects. Then suggest a fix.
List Minor findings, and problems that already existed and that the change
leaves as they were, as notes; they do not fail this check.

Pass when you find no such problem. Say briefly what you examined.
