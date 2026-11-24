# Build plan: the client core

The design is [client-core.md](client-core.md), approved 2026-11-23. This plan turns its work packages (section 8) into rounds. Each round is built, tested with the full suite, committed, beta tested, reviewed, fixed and retested before the next starts, as the [since_changes plan](since-changes-plan.md) did. Rules in force: no em-dashes; nothing ships on `main` without a green suite; a device-contract change is written into `spec-device.md` and the pull and push references in the same round as the code.

| Round | Packages | What exists at the end | Beta | Gate |
| --- | --- | --- | --- | --- |
| C1: the core | 1, 2, 3, 4 | `internal/client`: types and hooks, transport, the cycle (push then pull, cursor, staging with resume, groups, fallback, waiting pages, progress, single flight, cancellation, the pending-child `dropped` rule), retries with backoff carried across cycles, token refresh, 403 and 409 handling, `maxApplyRetries` and `apply-failed`; the fake server, the recording host, unit and property tests, the fixture recorder and the first conformance fixtures. `spec-device.md` and the pull reference updated for staging resume and the pending-child rule. | None beyond the suite: there is no host yet. One review of the hook contract as written, against the device contract. | Every case in section 4.5 recorded as a fixture; the suite green. |
| C2: TypeScript port | 10, the client parts of 12 | `sdk/typescript` from the example client, on contract (push before pull, the resync flow, retries), passing every conformance fixture; the example client replaced by the SDK plus a thin demo; the client guide rewritten around the SDKs. | The startup persona: an app written against the SDK and the guide alone, cold start to working sync, with the four storage rules implemented in the app. | All fixtures pass; the persona's app syncs with 0 stale rows and 0 unexpected 409s. |
| C3: Kotlin Multiplatform port | 11 | `sdk/kotlin` for Android and iOS, passing every fixture, with a Swift sample app. | A mobile persona on each platform, same brief as C2. | All fixtures pass on both platforms. |

Out of this plan: replication mode (design section 3, packages 5 to 9; deferred, and likely to use database credentials and the direct transport when it returns), the SQLite change-log adapter (optional, later package), wildcard scope claims, webhooks. Each is named in the design as later work.

Release: C1 and C2 ship together as v0.3.0 (the TypeScript SDK); C3 as v0.4.0 (Kotlin Multiplatform).
