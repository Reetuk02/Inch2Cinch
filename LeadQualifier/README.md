# Lead Intelligence System — explained production-style prototype

Runs with Python 3.10+ and the standard library. All sales messages are **drafts requiring human approval**; this program never sends them. This is a demonstration rubric, NOT a validated sales-conversion model.

## Run locally (VS Code / PowerShell)

```powershell
python -m unittest discover -v
python main.py --input leads_training.csv --as-of 2026-10-31 --outreach template --output-dir output_training_updated
python main.py --input leads_full_scale_100.csv --as-of 2026-10-31 --outreach template --output-dir output_fullscale_updated
```

Use a **new output folder** to avoid Excel locking a CSV that is open in another application. For LLM calls use `--outreach llm` after configuring `.env` from `.env.example`. Groq requests may hit rate limits or produce invalid JSON; failed batches fall back to templates with an error field. No live API success is claimed for this updated version.

## Scoring and three decisions

- Direct 10-point score: `0.70 * (source_score_5 * 2) + 0.30 * recency_score_10`.
- Source scores /10: demo=10, referral=8, sales call=6, LinkedIn=6, webinar=4, content download=4.
- Recency (days since last interaction, relative to `--as-of`): 0–30=10; 31–90=8; 91–180=6; 181–240=4; 241–365=3; 366–730=2; 731–1095=1; 1096+=0.
- QUALIFIED: score meets the threshold for its age group and all required fields are valid. If older than 240 days, this **only qualifies for a cautious re-engagement DRAFT**, not a claim of current buying intent.
- REVIEW: incomplete/unrecognized scoring input, missing identity, unresolved enabled business rule, or a complete score between the low cutoff and the age-specific qualifying threshold.
- REJECTED: score below configured soft rejection floor (`5.0/10`) or a confirmed, enabled business exclusion. A low score is **not** evidence of being legally prohibited from contacting the lead; it is a configurable sales triage decision.
- Age-specific qualifying thresholds: recent <=240 days: 7.0; 241–365: 7.5; 366–730: 7.5; 731+: 7.0. These are hypotheses and should be validated with actual sales outcomes.
- Company size is now an assumed 20% customer-fit factor; industry remains informational. Optional hard exclusions remain disabled.

## Developer guide

- `scoring.py`: validates input and configuration; computes the 10-point score; enforces a single ordered three-decision matrix. The `reasoning` text breaks down every scored factor, the age-group threshold, result, and next action. Inline comments explain why the order of rules matters.
- `outreach.py`: produces safe message drafts. Historical qualified leads receive **re-engagement**, not misleading "thanks for your recent demo" language. Batched LLM calls retry transient failures and use templates if they cannot recover.
- `main.py`: reads CSV rows, isolates bad records, ranks qualified leads, generates outreach, writes `lead_report.csv`, `lead_report.json`, `summary.json`, and logs errors. A nonzero exit status can indicate an outreach fallback even when reports are saved.
- `config.yaml`: JSON-compatible YAML, editable without dependencies. Update numerical thresholds and scoring bands here rather than changing Python code.
- `test_system.py`: checks scoring boundaries, three-way decisions, historical messaging, 100-lead reporting, and mocked API retry behavior.

### Fields to inspect

`decision` contains **qualified**, **review**, or **rejected**, without additional decisions. `reasoning` is a complete auditable explanation. `decision_flags` contains policy outcomes such as `below_rejection_floor` or `historical_interaction`. `validation_flags` contains data problems (e.g. `unknown_source`, `invalid_company_size`) and historical-current-intent warnings. `recommended_action` tells the sales team what human action follows. `outreach_status` always requires human approval for generated drafts.

## Example: historical inbound request

Alice Chen, CloudScale AI; request January 15, 2024; evaluated October 31, 2026. Source 10 * 50% = 5.0. Recency 1 * 30% = 0.3. Company size 50 *fit score* 10 * 20% = 2.0. **Score 7.3/10; QUALIFIED for cautious re-engagement draft, NOT asserted to be ready to buy now.** The report flags `historical_interest_not_current_intent` and requires human approval before contact.

## Data notes

The supplied training CSV has **29 data rows**, despite the assignment description saying 30. The full-scale input has 100. Current outputs were tested using the actual CSV content. Without outcome labels, the 5/7/7.5 thresholds are illustrative decisions and require business review.

## Explanation format and code contracts

Each scored record contains `priority` (`HIGH`, `MEDIUM`, or `LOW`) and
a multi-line `reasoning` field with `Reasoning:` followed by bullets:
verified source contribution, interaction-age contribution, informational
company-size scoring and industry context, flags, total out of 10, and decision/action.

`priority` reflects the **policy decision** rather than a validated conversion
probability: qualified = HIGH, review = MEDIUM, rejected = LOW. Historical
QUALIFIED means a *human-approved re-engagement draft candidate*, not current
buying intent. The company-size scores assume an illustrative SMB-oriented ICP; they are not validated sales-team preferences. Industry continues to contribute zero points.

Every module-level function now has an `Inputs`/`Output` docstring. The
`qualify()` function makes no network calls, while `generate_batch_outreach()`
mutates its input qualified leads with outreach drafts.

## Updated 3-factor policy (October 2026 demonstration)

The qualification score is **directly out of 10**, using exactly three scored factors:

| Factor | Weight | Evidence | Source of assumptions |
|---|---:|---|---|
| Lead acquisition source | 50% | `source` | Configurable engagement ranking |
| Days since last interaction | 30% | `last_interaction_date` and `--as-of` | Configurable age bands |
| Company-size fit | 20% | `company_size` | **HYPOTHETICAL** ideal customer profile; requires sales-team approval |

**Company-size fit bands** (employees): 1–10 → 2/10; 11–50 → 10/10; 51–200 → 10/10; 201–500 → 8/10; 501–5,000 → 4/10; 5,001+ → 2/10. These bands model an SMB-oriented hypothetical customer segment. **A mid-market SaaS seller does not by itself prove an SMB ICP.** Change these values with real business input before production use. No company sizes are disqualified automatically just for being outside the preferred range.

**Formula**: `total_10 = 0.50 × source_score_10 + 0.30 × recency_score_10 + 0.20 × company_size_score_10`.

A missing/invalid company size produces `REVIEW`, a validation flag and a *provisional* score; it is not silently treated as an unattractive lead. Date/source errors and duplicate supplied IDs also produce `REVIEW`. The final decision is always exactly `qualified`, `review`, or `rejected`. A historical QUALIFIED result means **candidate for human-approved re-engagement**, never verified current purchase intent. The existing age-specific qualification thresholds and low-score rejection floor are configurable **unvalidated hypotheses** and need re-calibration using actual conversion outcomes after changing weights.

### Insertion IDs and duplicates

`record_id` is automatically generated as `R<row-number>-<short-content-hash>` and remains stable for the same file in the same ordering. `lead_id` can optionally be supplied as an extra CSV column. If provided, repeated `lead_id` values are flagged `duplicate_lead_id`, both rows are held for REVIEW, and neither is sent to message generation. If no input `lead_id` is present, the program generates `L00001`, `L00002`, etc. **Generated IDs and record IDs are not permanent CRM identifiers** across reordered files; production persistence requires a stable upstream CRM ID and deduplication policy.

### Report files

`lead_report.csv` and `lead_report.json` list each lead's `record_id`, decision, itemized source/recency/size contributions, validation/decision flags, priority, recommended action, and outreach source/error. `summary.json` includes total counts, source breakdown (`llm`, `template`, `template_fallback`, `none`), validation-flag counts, flagged and rejected IDs, 3–5 decision examples and up to five outreach examples. The messages are drafts only; no emails are sent.

### Controlled tests (no Groq credits)

Run `python -m unittest discover -v`. Tests include 100-lead processing, invalid/blank/future dates, zero/negative/text company size, both identities absent, duplicate input IDs, simulated successful Groq JSON response, 429 retries, malformed JSON recovery, fallback error logging and summary output. **These mocks do not establish that live Groq will always succeed**; live model validity, quota, network policies and production capacity must be checked separately.

### Known limitations

- Three factors are now present, meeting the rubric's 3–5-factor *count*, but the company-size ICP is a simulated assumption, not verified fit.
- Older input dates from 2023–2024 are evaluated relative to the specified `--as-of`; never represent historical signals as recent buying intent.
- The 7.0/7.5 thresholds and 5.0 low-score rejection floor are not statistically optimized because there are no conversion outcome labels.
- The CLI is batch-based, not a transactionally checkpointed CRM integration; no resume/idempotent downstream send pipeline is implemented.
- Rate limits may still cause controlled fallback. A successful report does not imply all outreach is LLM-generated.
