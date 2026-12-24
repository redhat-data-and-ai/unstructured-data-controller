# Reviewing changes

This file describes what a good review of this repository looks for. It is written
for people and for AI reviewers alike: CodeRabbit reads it on every pull request,
and Claude Code's `/code-review` reads it locally. See
[docs/code-review.md](docs/code-review.md) for how that wiring works.

How we write code lives in [.claude/CLAUDE.md](.claude/CLAUDE.md) and
[.claude/rules/](.claude/rules/). This file links to those conventions rather than
restating them. It says what to pay attention to when judging a change, and why.

## How to use this file

The first angles are where a miss does the most damage to data and users. The ones
after them are not lower priority: scope, design, structure, readability and
naming decide whether the code stays easy to change, and they weigh as much here
as correctness. Each angle says what we care about and why, then lists questions
that have surfaced real problems in this codebase before. They are starting
points, not a checklist. Follow the evidence wherever it leads, skip what does not
apply, and report a problem even if no angle mentions it.

A few habits make a review useful:

- **Spend attention where it matters.** Do not bikeshed. A matter of taste that
  the conventions do not settle is not worth a thread, and a review that argues
  over one while missing a design problem has failed. Naming, readability,
  comments and where code lives are not matters of taste here; review them.
- **Show the failure.** Trace a concrete scenario through the actual code path:
  the input, the branch it takes, and the wrong result. Cite `file:line`. Back the
  claim with a test, a reproduction or a link to the authoritative doc or sibling
  code when you can, and say plainly what you could not verify. For scope,
  design, structure and readability findings, show the concrete cost instead: the
  name that misleads, the change that belongs elsewhere, the next stage that would
  need a special case.
- **Separate what the change introduces from what it inherits.** A bug the change
  adds or makes worse belongs in this review. A pre-existing one belongs in its own
  issue or pull request, unless the change cannot be correct without fixing it.
- **Say how much it matters.** Use three levels:
  - *Blocking*: wrong data, lost data, a security hole, or broken behaviour on
    merge.
  - *Should fix*: a real defect or convention break that can be fixed in this pull
    request.
  - *Minor*: worth doing, harmless to defer.

  In Claude Code's `/code-review` terms, Blocking and Should fix findings,
  including design, scope, structure and readability problems, are *Important*,
  and Minor findings are *Nit*. In CodeRabbit's terms, Critical and
  Major are Blocking, Minor is Should fix, and Trivial and Info are Minor.
- **Propose the fix.** One line on what is wrong, then what you would change.
  Suggested code should be complete and pass `make lint` and `make test`.
- **Defer on purpose.** Improvements that should not block the merge go to a
  tracked follow-up rather than being dropped or argued indefinitely.
- **On re-review, close the loop.** Check each open thread against the latest
  commit and say whether it is fixed, partly addressed or still open. Treat a
  previously fixed problem that comes back as blocking.

### Leave to the tools

CI enforces these on every pull request, so do not spend review attention on them
unless the tool itself is being weakened:

- formatting, vet and lint findings: `make lint` (`.golangci.yml`, `.yamllint`)
- unit and end-to-end tests passing: the workflows in `.github/workflows/`

Secret scanners also run (CodeRabbit's `gitleaks`, and the optional pre-commit
hooks), but nothing in CI blocks on them, so keep looking for secrets yourself.

Do not review generated or vendored files (`vendor/`, `zz_generated.deepcopy.go`,
`config/crd/bases/`, `go.sum`) beyond checking that they were regenerated rather
than edited by hand.

## 1. Does it solve the problem

A change earns its merge by doing what its pull request and linked issue set out
to do, for every input the API accepts, not only the example the author tried.
Shapes the code cannot handle should be rejected loudly rather than producing a
quietly wrong result.

- Does the change do what the description and linked issue ask? Is anything asked
  for missing? Does it match what was already agreed in an earlier discussion or
  design, and if it departs from that, does it say why?
- Does it hold for every configuration validation allows: several source stages,
  none at all, spec order that differs from dependency order, non-default
  providers, endpoints or regions?
- Does it only work because of a current enum value, default or ordering? Would a
  new value drop data instead of failing?
- Do counts, totals and states mean what they say? Are joins and aggregations one
  row per entity, pagination deterministic, and only real items counted?
- Can derived keys, names or hashes collide for different inputs and end up
  sharing state?

## 2. Failure paths and silent data loss

This system moves critical data, and the most damaging bugs live on the paths
where something goes wrong. Trace each failure branch to its end state.

- When a step fails midway, is completed work kept? Does every give-up branch do
  the same bookkeeping as success (record written, status updated, attempts
  bounded)?
- Can a failure be stored or reported as success: an empty file, a `Ready`
  condition, a skipped item whose only trace is a log line?
- Can a retry run forever, or can a retry or fan-out strategy cause the failure it
  is retrying?
- Are slots, task ownership and counters released exactly once, and only when the
  work really finished? What happens to them after a restart?
- Does one bad item sink the good ones, or does a systemic fault (every input
  rejected) pass as a quiet empty result?
- Can a failure marker be mistaken downstream for real output, or overwrite good
  output?

## 3. Error handling

Every error must be handled. Errors are how the system tells callers and operators
what went wrong, so they must be checked, carry context, stay matchable and be
classified by what they actually say. The conventions are in `.claude/CLAUDE.md`
under "Error Handling" and "Go Style".

- Is any error dropped, discarded or hidden inside an `if err == nil` branch? If
  so, does the same pattern appear elsewhere in the change?
- Is the classification right: retryable or not, the caller's fault or ours, this
  item or the whole request? Do HTTP status codes say who is at fault?
- Do fallbacks and retries trigger only for the error they exist for, and keep the
  original cause?
- Are resources released on every exit path, nested optional pointers checked, and
  typed errors kept rather than flattened to strings?

## 4. Blast radius

A change can be correct on its own and still break a downstream reader, a sibling
feature or an existing deployment. These findings are rarer than most, but they
are usually the ones that block a merge.

- Does data written by one stage reach the next? Does the watch or predicate that
  wakes the downstream controller fire for it?
- Do existing readers, queries and tools still behave when they meet new record
  types, new fields or a changed layout?
- Does the change rely on a contract with something outside this repository (a
  schema, a column, a status string, a positional pairing)? Is that contract
  written down, and has the author confirmed the other side?
- What happens to objects and data written by older versions? Is there a fallback
  or a backfill, and does an "unchanged, skip" fast path leave old data behind?
- Does a changed default alter cost or behaviour for users who did nothing?

## 5. Fit with the rest of the system

A pull request is usually written with one feature in mind, and a narrow focus can
ship that feature at the expense of the rest of the system. Judge the change from
the whole codebase's point of view, not only the feature's: it should fit the way
the rest of the code works and the direction it is heading, and leave every other
feature working as it did. Design consistency is covered by sections 9 and 12;
this angle is about what the change does to everything else.

- Has the change been considered beyond the files it touches? Who else calls the
  shared function, helper, type, predicate or setting it changes, and do those
  paths still behave correctly?
- Does it bend shared code to suit one feature, such as a special-case parameter,
  a flag or an early return for one stage, in a way that alters behaviour for
  every other caller?
- Was anything weakened to get the feature out: a check removed, a test skipped or
  loosened, a validation relaxed, an error swallowed, a limit or timeout raised?
- Does the pull request say what else it affects and how the author checked it?
  A change to shared code with no word about its other users is a signal to look
  harder.

## 6. Security and untrusted input

The project handles sensitive data and runs in environments we do not control.
Look for every path where internals, credentials or user content can escape, and
every place where outside input can steer behaviour or exhaust resources.

- Can a raw error (hosts, URLs, account details, echoed user content) reach an API
  response, an MCP tool result, CR status or a stored record that users read?
  Logs are not a free pass either: unbounded upstream bodies or user content in
  logs are a leak and a flood.
- Are user-supplied values validated or escaped before they become SQL
  identifiers, LIKE patterns, URLs, file or storage paths? Can a crafted name
  reach another pipeline's data?
- Is every new grant needed? RBAC stays namespace-scoped and minimal, and
  destructive operations are guarded and never on by default.
- Do new entry points run the same authorization as existing ones, before they
  resolve the resource? Are credentials revoked fully on failure or removal?
- Is everything driven by outside data bounded (response size, memory against pod
  limits, fan-out, retries) and does it honour context cancellation? Is data read
  back from storage treated as untrusted?
- Does the diff, a commit message or the pull request description add
  credentials, internal hostnames or URLs, or company-specific information?
- Do `Dockerfile*` and `.github/workflows/**` changes keep secrets out of build
  args and logs, pin actions, and use the narrowest permissions?

## 7. Controllers and Kubernetes conventions

Reconcilers must be level-triggered, idempotent and convergent. The details are
in [.claude/rules/controllers.md](.claude/rules/controllers.md); the questions
below are where changes most often go wrong.

- Do watches and predicates fire for every event the controller depends on:
  upstream stage writes, referenced Secrets, deletion, parent changes? Could a
  filter drop one silently?
- Does reconcile converge on updates and removals as well as creation, without
  recreating external objects on every pass?
- Does every create path have a cleanup path, through owner references or a
  project-namespaced finalizer?
- Is state observed from the real system rather than inferred from a local field?
  Does it converge when dependencies arrive late or out of order?
- Are status writes conflict-safe patches with the error recorded on the CR, and
  is skip logic kept out of `Reconcile()`?

## 8. API design

CRDs are a published contract that people write by hand and that is hard to change
later. Fields should be minimal and able to grow, and invalid specs should be
refused at admission rather than failing at reconcile. See
[.claude/rules/api-types.md](.claude/rules/api-types.md).

- Is each new field needed, not redundant with another, of the right type, and
  something a user naturally knows rather than an internal detail?
- Are collections lists of named subobjects with merge keys, so the schema can
  grow?
- Can markers or CEL enforce the constraint at admission? Conversely, does
  controller code re-check what admission already guarantees? Is each validation
  backed by a real rule rather than an assumed convention?
- Does a field's doc promise something the code does not enforce, or hide what the
  value is really used for (for example, a storage path)?
- When `api/v1alpha1/` changes, do the CRDs in `config/crd/bases/` and
  `zz_generated.deepcopy.go` change with it? Nothing in CI catches a forgotten
  `make manifests generate`.
- Do names, enums, print columns and samples follow the other CRDs?

## 9. Architecture and design

Design decisions are the most expensive to undo. The pipeline is built from
loosely coupled stages: each stage consumes the previous stage's output and knows
nothing else about it, so the pipeline spec can add, remove and reorder stages.
Changes should keep it that way and grow by extension rather than by special
cases. The layout is described under "Architecture" in `.claude/CLAUDE.md`.

- Do stages stay loosely coupled, or does one stage now depend on another's
  internals, type or position in the pipeline?
- When the next source, stage, provider or destination arrives, will it plug in
  through an interface, or will someone add another `if` or `switch` case to code
  that should not care? Is a type switch or a boolean flag standing in for an
  interface?
- Is behaviour derived from the spec and the data, rather than from assumptions
  about which stages exist or in what order?
- Does the design hold at ten times the pipelines, stages or files? What grows on
  every reconcile?
- Will a shortcut taken now force a redesign later? If the trade-off is deliberate,
  does the pull request say so?
- Does a change that departs from the documented layout explain why?

## 10. Code structure and placement

One level below architecture: how the change is organised into packages, files,
types and functions. Good structure puts things where a reader expects them and
lets each piece be understood on its own.

- Does each piece live in the package that owns its concept: constants beside the
  type or package they describe, types in the package that gives them behaviour,
  shared helpers in `internal/controller/controllerutils` or `pkg/` rather than in
  one controller?
- Is the logic in the layer that owns its context, or does it re-infer state it
  lost on the way? Has a generic package learned about one use case or vendor?
- Is the code base growing more than the problem needs: a new file for a few
  lines, a package for one function, wrappers that only forward, types that mirror
  existing ones?
- Does each function do one thing at one level of abstraction, take only what it
  needs, and follow the same contract as its siblings?
- Are shared clients created once with a clear lifecycle, rather than rebuilt on
  every reconcile or cached with no owner?

## 11. Scope: one problem at a time

A pull request should solve the one problem it set out to solve, with the least
code that solves it well. A change that boils the ocean is hard to review, hard to
revert, and hides its real risk among everything else it touches. The question
asked most often in review here is "why is this needed?".

- Does each new type, field, file, flag or CI job earn its place now, or is it for
  a feature that has not landed?
- Is it rebuilding something the platform already gives us: owner references
  instead of a finalizer, the work queue's backoff instead of a retry loop,
  admission validation instead of controller checks?
- Is anything unrelated to the stated purpose riding along (refactors, a rework of
  a neighbouring subsystem, large generated diffs) that should be its own pull
  request?
- Does it overlap an open pull request or parallel work? Check the related pull
  requests before reviewing in depth.
- Is anything left unused: dead branches, stale TODOs, leftover debugging?

## 12. Reuse and consistency

Parallel copies drift, and the next fix then has to be applied by hand in several
places.

- Does the codebase already do this? (For libraries outside it, see the next
  angle.)
- Is the same computation now in two places with slightly different details, so
  the two can disagree?
- Are values that must match elsewhere (status strings, source types, secret keys)
  built from shared constants, with a test pinning them where they cross packages?
- Does a new source or stage go through the shared flow and interface, and follow
  the patterns `main` uses today rather than ones it has since replaced? Or does it
  build an island that the next contributor has to learn separately?

## 13. Proven libraries over custom code

Every line we write is a line we maintain, test and secure. When a well-maintained
library that the community already relies on solves the problem, using it is
usually safer than writing our own: it has met the edge cases we have not. Being
vendored already is not a requirement; see "Principles" in `.claude/CLAUDE.md`.

- Does the Go standard library, a Kubernetes library already in use, or the
  vendor's SDK already do this? Common examples: backoff and retry
  (`k8s.io/apimachinery/pkg/util/wait`, `k8s.io/client-go/util/retry`), sets and
  pointers (`k8s.io/apimachinery/pkg/util/sets`, `k8s.io/utils/ptr`), `slices` and
  `maps`, and SDK paginators, retryers and endpoint resolution.
- Is the change hand-rolling a parser, client, protocol, cache, rate limiter or file
  format that a recognised library implements to the specification?
- If a new dependency is proposed, is it actively maintained, widely used, licensed
  compatibly with Apache 2.0 and free of known vulnerabilities? Is it added with
  `go mod tidy && go mod vendor` and verified against `go.sum`?
- Conversely, is a dependency pulled in for a few trivial lines, or one that is
  abandoned, obscure or far larger than the need?

## 14. Readability, flow and comments

Code is read far more often than it is written, usually by someone debugging it
under pressure. It should read top to bottom as an explanation of what happens.

- Can a reader follow the main path without jumping around: the happy path at the
  lowest indentation, early returns for errors and edge cases, steps in the order
  they happen?
- Is anything more clever or abstract than it needs to be: indirection that
  neither shortens nor abstracts anything, generics or reflection where plain code
  works, deeply nested conditions?
- Does the code use the construct that fits locally: a table of cases rather than
  a long `if`/`else` chain, a small helper rather than a repeated block?
- Do comments guide the reader where the code cannot, such as why a branch exists,
  what a non-obvious value means, or what state the code relies on at that point?
  Is a non-obvious step, branch or invariant left without the line a reader needs?
  Are comments concise yet complete, describing the code as it is now rather than
  its history or the debate behind it, and is there none that only restates the
  code? See "Comments" in `.claude/CLAUDE.md`.
- Would someone new to this code understand the function without first reading
  three others?

## 15. Naming

Names are the first documentation a reader sees. They should say exactly what a
thing is or does, in as few words as that takes. The conventions are in
`.claude/CLAUDE.md` under "Naming".

- Does the name describe what the thing does now? A getter that creates, or a type
  whose scope has outgrown its name, should be renamed.
- Is it as short as it can be while staying unambiguous where it is used? A name
  that repeats its package or type is noise; one that hides its meaning (`d`,
  `tmp`, `data`) is worse.
- Do config and secret keys say which component and purpose they serve?
- After a rename, do comments, files, samples and docs still match?

## 16. Efficiency

Reconcilers and MCP tools run constantly against external services, so waste
compounds into cost, latency and rate limits.

- Are there redundant external calls, repeated decodes of the same bytes, or list
  calls on every reconcile that a cache or an existing lookup would cover?
- Does cost grow with input in a way that matters at real sizes (items times pages,
  regions times area)? If performance is the point of the change, is there a
  measurement?
- For MCP tools, is the response sized for a model's context? A larger default is
  a cost every existing caller pays.

## 17. Tests

Tests are how this project keeps critical data paths from regressing. A test earns
its place only if it would catch a real break in logic that matters; a test that
exists for coverage or ceremony is maintenance with no protection. Ask three
things of every change: is it tested at the right level, does each test add value,
and are the angles that matter covered? The conventions are in
[.claude/rules/tests.md](.claude/rules/tests.md).

**The right level.** Unit tests (with envtest where Kubernetes is involved) suit
logic that can be exercised in isolation. Some behaviour only shows up end to end,
in `test/e2e/` on a Kind cluster.

- Does this change need an end-to-end test, and if so, is it there? Typical signs:
  data has to flow across stages or controllers; a watch, predicate, manifest, RBAC
  rule or deployment change decides whether anything happens at all; access is
  granted or revoked; admission validation must refuse a bad CR; or the behaviour
  depends on a real external service.
- If unit tests are enough, is that because the logic truly stands alone, or
  because the end-to-end path was skipped? If an end-to-end test is missing, name
  the scenario it should cover.

**Value, not volume.**

- Would the test fail if the code were wrong? Watch for assertions on objects the
  code never touched, mocks that only check the mock, fixtures too uniform to catch
  an offset, and tests that restate the implementation line by line.
- Is the core logic tested directly (query builders, handlers, tools, branching
  helpers), rather than only the trivial getters and pure helpers around it?
- Does each fixed bug come with a test that fails without the fix?

**The angles that matter.** Think about how this code can be wrong in production
and check the tests cover those ways, not just the example that motivated it:

- the error paths, each asserting the specific error, status or condition;
- edge inputs: empty, missing, very large, paginated, unusual characters, values
  the API accepts but the author did not try;
- reconcile run twice, after a restart, with dependencies arriving late, and with
  objects written by an older version;
- the negative side of anything that grants access or changes external state:
  denied access is denied, removal revokes, invalid input is refused;
- other features that run through the changed code, so a regression there would
  fail a test.

Tests should also be stable: no sleeps, no shared ports, nothing commented out,
and no drop in coverage when code moves.

## 18. Docs, samples and model-facing text

Docs, samples and tool descriptions are read by people and by models that repeat
them to users. They must match what the code does.

- Do docs and samples reflect the new behaviour with realistic, complete usage? Are
  statements this change makes wrong corrected?
- Do new tools and endpoints document their inputs, outputs, auth and limits as
  well as the existing ones do?
- Does a tool's description or summary match its payload, in the same units? Does
  an error message steer a model to a sensible next step rather than a dead end?
- Are upgrade effects that operators need to know about called out?
- Do samples, tests, docs, comments and tool descriptions use placeholders
  (`example.com`, `my-bucket`, `YOUR_FOLDER_ID`, generic globs) rather than
  deployment-specific values: real hostnames, bucket names, folder or account
  IDs, personal or fork image registries, ticket references, or internal team
  and product names?

## 19. Operability and portability

This is an open source operator that others deploy in environments we cannot see.
A change has to ship what it needs to run, configure itself explicitly, and be
debuggable from the outside.

- Does the code assume one organisation's environment names, prefixes or values
  that should come from configuration?
- Are features switched by explicit configuration that is validated at startup,
  rather than by whether an environment variable happens to exist?
- Is everything needed to run included: manifests, image builds, realistic resource
  sizes, `make` targets that do one job with correct prerequisites? Does it follow
  the kubebuilder scaffolding's workflows rather than working around them?
- Can an operator debug it from logs and status alone: identifiers on skip and retry
  paths, expected conditions at info level, no log floods?
