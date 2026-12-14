# Decision matrix — three outcomes only

**Score**: `0.70 × source_score_10 + 0.30 × recency_score_10`.

| Last interaction age | Recency score / 10 | QUALIFIED at score |
|---|---:|---:|
| 0–30 days | 10 | 7.0 |
| 31–90 days | 8 | 7.0 |
| 91–180 days | 6 | 7.0 |
| 181–240 days | 4 | 7.0 |
| 241–365 days | 3 | 7.5 (re-engagement draft) |
| 366–730 days | 2 | 7.5 (re-engagement draft) |
| 731–1095 days | 1 | 7.0 (historical re-engagement draft) |
| 1096+ days | 0 | 7.0 (historical re-engagement draft) |

For valid, complete records: score >= age-band threshold means **QUALIFIED**; score < 5.0 means **REJECTED**; otherwise **REVIEW**. Uncertain required fields and unknown sources become REVIEW, while confirmed enabled exclusions become REJECTED. All historical qualified leads are re-engagement *candidates* only and need human approval. The same date rules work for future years; age is always calculated from `--as-of`.

**Examples (as of 2026-10-31)**: Alice Chen, 2024 inbound demo, score 7.3 -> QUALIFIED for re-engagement draft; Bob Rodriguez, 2024 LinkedIn, score 4.5 -> REJECTED (low score); David Moore, 2024 referral, score 5.9 -> REVIEW. These outcomes are configurable **hypotheses**, not measured conversion probabilities.

**Flags**: `decision_flags` identify which policy rule selected the decision. `validation_flags` identify data issues or the historical-interest caution. `reasoning` explains factor contributions and the chosen action. No industry or company-size fit points are invented.

## New company-size third factor

The former 70% source + 30% recency scoring was changed to 50% source + 30% recency + **20% company-size fit**. The company-size bands in `config.yaml` are hypothetical, not an established client ICP. The same numeric qualification/rejection thresholds remain initial assumptions and should be revisited when conversion data becomes available. Missing or invalid company size triggers REVIEW because it is now a required scoring factor. Reasoning itemizes each weighted contribution and the reason for the final decision.
