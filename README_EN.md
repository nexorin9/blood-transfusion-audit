# Clinical Blood Transfusion Audit Closure System

> A resident intake console for the blood bank: every blood bag walks the nine mandatory stages on screen, and any stage that overruns, breaks the chain, or misses a required field is reported to the responsible department on the spot. After closure, one command exports a per-bag audit record ready for clinical blood-use review.

## 1. What it is, and who it is for

`blood-transfusion-audit` closes the loop over the full nine-stage clinical blood transfusion workflow required by 国卫医发〔2018〕8号 第十七条 (NHC circular 2018 No. 8, Article 17): blood request → approval → crossmatch → issue → transfusion → observation → post-transfusion management. It serves hospital blood-bank issuing and review desks, bedside clinicians and nurses, the medical-affairs quality-control desk, and the information-department interface team.

The problem is specific: **a missing stage in the transfusion chain usually surfaces only weeks later, when someone reconciles the monthly spreadsheets.** This system moves that finding to the moment it happens — a bag enters the chain and lights up on screen within 3 seconds, an overdue stage is charged to the responsible department immediately, and every verdict links back to the exact row and column of the original record.

Judgement is deterministic: a stage state machine plus fixed rules, **no model in the loop**, and no clinical appropriateness conclusions — only missing-item, deadline, ordering and consistency checks, all handed to a human for review.

| Role | When they use it | What they get |
|------|------------------|---------------|
| Blood-bank issuing / review desk | Opens the console at the morning handover | Every in-flight bag, the stage it is stuck on, and for how long |
| Clinician | Files a blood request, runs the transfusion | The next responsible person and deadline travel with the chain |
| Bedside nurse | Observes at the bedside, manages post-transfusion care | Three fields to fill back; unfilled stages are flagged and escalated to the head nurse |
| Medical-affairs QC desk | Daily sweep of open chains, monthly export of audit drafts | Missed stages reported on the spot; one-click per-bag export of the blood-use audit record |
| Information-department interface team | When an interface goes down and the chain breaks | Channel turns red, with failure count, last success time and automatic fallback to file delivery |

## 2. Core capabilities

- **Nine stages per bag, the stuck stage visible on the spot** — each stage carries its owner (staff ID + department) and deadline; an overrun is judged a missed stage and charged to that department, with no waiting for month-end.
- **Accurate verdicts, no alert storms** — stages completed on time are not misses; genuine overruns are reported **per stage**, never merged, and each stage is judged only once, so the duty person is not spammed.
- **Every verdict links back to the original record** — the basis points at "row N of the delivery sheet · column name" or "FHIR resource id · field path", so a reviewer can check the source without going back and forth.
- **Dirty bedside paperwork is still accepted, and dirty data is never silently corrected** — GB18030 rare characters, merged headers, missing columns, nulls and dirty rows are handled item by item; malformed timestamps are kept verbatim and flagged rather than quietly rewritten (a `2026/1/3` never becomes `2026-01-03`).
- **Closure means closure** — the chain closes only after post-transfusion management is **successfully written back to the EMR**; merely appearing on screen does not count.
- **Responsibility follows the shift, and nobody is blamed for being unreachable** — picking up a stage signs a lease (length derived from that stage's deadline); an expired lease is reclaimed automatically and routed to a fallback (backup person → same tier → blood-bank duty desk), with every hop recorded. If nobody is on duty the stage **stays put, flagged red**, instead of being quietly handed to a side post.
- **A downed channel is flagged red immediately and clears itself** — after consecutive probe failures reach the threshold the channel goes on sentinel (red + backup owner), and a recovering probe clears the sentinel and re-queues the affected bags automatically.
- **At capacity the system refuses first, and explains why** — new bags are rejected once in-flight volume hits the cap, with the actual count and the cap recorded in an append-only ledger; emergency cases get a separate quota whose exemption approval must be traceable.
- **Alerts reach the hospital's own work group and escalate upward** — each alert names the bag, the stage, the department and how long it is overdue, ends with a deep link to that bag, and opens an escalation ticket (head nurse → blood bank → medical affairs) that moves up a level on its own if unanswered.
- **When blood-bank and bedside records disagree, the system does not pick a side** — both versions stay on the chain; before issue the blood bank rules, after issue the bedside rules; a conflict **straddling the issue time leaves the stage unadvanced and flagged for arbitration**, and the ruling (reason mandatory) is written back to the chain.
- **Month-end drafts go straight to medical affairs** — one command produces the audit record (xlsx: one row per bag, nine detail rows per bag, verdicts and bases listed item by item) plus a printable A4 HTML version; the stage times on the draft are the business timestamps recorded in the source, so a reviewer can re-verify them independently.
- **"We say it is closed" and "the record really is in the chart" are reconciled separately** — a daily reconciliation compares each bag against the EMR, lists three kinds of difference with per-item handling advice, and never reports a record as lost merely because the read-back failed.
- **Holds up under real load** — 1,000 in-flight bags with 200 concurrent bedside callbacks were tested: stage-advance latency P50 / P95 / P99 = 133 / 200 / 226 ms (threshold 300 ms), error rate 0, and the first screen returned data in 475 ms during the stress run.

## 3. Quick Start

Requires Python ≥ 3.10. The `replay` path uses the standard library only; the resident console and outbound write-back need the service-side dependencies in `requirements.txt` (FastAPI / uvicorn / SQLAlchemy / httpx / openpyxl). Fonts and icons are bundled locally — no CDN, no external network.

```bash
cd blood-transfusion-audit
python3 -m venv .venv && source .venv/bin/activate
python3 -m pip install -r requirements.txt && python3 -m pip install -e .
cp src/blood_audit/.env.example .env   # fill in with your hospital's real values
python3 -m blood_audit.cli selfcheck   # startup self-check: what is missing and which system to fetch it from
```

Start the resident console and open the browser — the first screen is the in-flight bag list:

```bash
python -m blood_audit.serve              # resident intake console (HTTP + SSE)
```

Verify against the dirty bedside delivery sheet shipped with the tests, then inspect the produced artefacts:

```bash
python3 -m pytest tests/ -q
python3 -m blood_audit.cli replay --input tests/fixtures/bedside_delivery_dirty.csv
ls out/ && grep BT-2026-0003 out/verdicts.csv
```

Other subcommands: `cli export` (audit record xlsx + printable HTML), `cli reconcile` (daily chain-vs-EMR reconciliation), `cli gold-matrix` (verdict engine against the hand-labelled set), `cli duty-roster` (who is on duty and the handover list), `cli error-codes` / `cli failure-modes` (error-code table and failure paths). Full parameter and endpoint tables: [`docs/cli.md`](docs/cli.md); in-hospital deployment steps: [`docs/install.md`](docs/install.md).

## 4. Repository structure

```
blood-transfusion-audit/
├── README.md          # Chinese counterpart of this file: full product guide (install → configure → use → verify)
├── docs/              # CLI/endpoints/config/error codes, artefact samples, design system, install guide, screenshots
├── src/blood_audit/   # core package: intake adapters, stage state machine, routing, sentinel, write-back, console UI
├── scripts/           # real-render screenshots, smoke tests, load benchmark, end-to-end regression, release check
├── tests/             # gold set (hand-labelled), stress set, fixtures, per-module regression cases
├── reports/           # committed evidence: gold matrix, misjudgement list, scale benchmark, end-to-end run
├── tokens.css         # single source of truth for design tokens (colour, type scale, spacing, motion)
├── deploy/            # systemd unit, Dockerfile
└── .env.example       # credential slots, all read from environment variables
```

Full documentation: see README.md (Chinese)

---

## Follow Us

Scan the QR code to follow our official account for updates and community access:

![Follow Us](qrcode.jpg)