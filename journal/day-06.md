# Day 6: never charge twice (notes)

**Date:** 29 Dec 2026 · **Build:** idempotency keys on submit, `usage_ledger` + `attempts` tables, provider
`Idempotency-Key`, reaper reconciliation, consistency checker, 100-kill crash test, mutation test

---

## 1. Two places duplicates come from

```
Client ──POST /jobs──▶ API ──▶ jobs ──claim──▶ Worker ──call──▶ Provider ──commit──▶ results + ledger
   ① network drops, client retries                  ② worker crashes / times out after the call
```

| | Who is billed twice | Fix | Fully fixable? |
|---|---|---|---|
| ① duplicate submit | the **tenant** (2 jobs, 2 charges) | client `Idempotency-Key`, unique in DB, key + jobs in one transaction | ✅ (we own the server) |
| ② crash/timeout after call | **us** (provider runs it twice) | provider idempotency key + count orphaned attempts | ❌ only if the provider honours keys, and only for finished calls |
| ledger written separately from done | the **tenant** (or never billed) | ledger + result + done in ONE transaction, `PRIMARY KEY (job_id)` | ✅ |

## 2. Check-then-act race
`SELECT key` → not found → `INSERT`: two requests 1 ms apart both see "not found" → 2 × 10K jobs.
A UNIQUE / PRIMARY KEY makes check + insert one atomic step:

| First request is… | Second insert |
|---|---|
| committed | fails at once (`unique_violation`) |
| not committed yet | **waits**, then fails (or succeeds if the first rolled back) |

Code: `INSERT … ON CONFLICT (key) DO NOTHING RETURNING …`: a row back = you're first; none = it's a retry.

## 3. The same rule, three times today
**The record that work happened and the work itself commit together.**
- key + jobs (submit) · claim + attempt row · done + result + ledger + attempt closed.

## 4. Exactly-once delivery vs effects
- **Delivery** (provider runs it once): impossible in general. A crash or timeout leaves us unsure.
- **Effects** (one result, one charge): achievable. Our own DB dedupes with one transaction + a unique key.
- A timeout is the **total** wait from the start of the call, not extra time after it. At the timeout the worker gives
  up on the call; the provider may finish anyway and bill us.

## 5. Numbers
- 10 concurrent same-key submits: 1 first, 9 replays, 3 jobs in the table, different body → 422.
- 20K jobs, 100 kills: 0 duplicate charges, 0 lost, all 12 invariants 0.
- Provider billed twice: 993 (keys ignored) vs 9 (keys honoured; the 9 = retries during 3 s hangs with a 1 s timeout).
- Mutant (ledger in its own transaction): `done_without_charge` = 85. The checker catches the bug.

## Teach-back
The ledger row goes in the same transaction as the result, because if it is in different transactions, then when the
result is stored and then the worker gets crashed, it is not added in the ledger table. It means that work is done but
it's never counted or billed. The platform still paid twice because sometimes when the LLM response is slow, the worker
gets timed out, drops that job, and a different worker takes that job and calls it. So here the idempotency key is also
not helpful because we get a second call even before getting the result of the first call.

*Tutor additions:*
- *The other half of the rule: written in the other order (ledger first, then done), a crash would bill the tenant and
  the retry would try to bill again. One transaction means a crash leaves neither, so the retry writes both exactly once.*
- *Second way the platform pays twice: the worker crashes* after *the provider answered but before commit. Here the
  provider key* does *help (the first call finished, so the retry gets a free replay: 993 → 9 doubles), but only if the
  provider honours keys. Either way the cost is ours, never the tenant's, and `orphaned` attempts let us count it.*

## Recall
1. Why is exactly-once delivery impossible while exactly-once effects are achievable?
2. What must be in the same transaction when a job completes, and why?
3. Provider call succeeded, then the worker crashed before commit: what happens, and who pays twice?
4. Why does "SELECT then INSERT" fail for idempotency keys, and what fixes it?
5. Why can a provider idempotency key still allow a double charge?

---
Answers: see `recall/cards.csv` (day-06).
