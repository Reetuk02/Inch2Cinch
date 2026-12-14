"""Deterministic qualification policy. All values come from config.yaml."""
import datetime as dt
import math
import re

FIELDS = ('name','company','company_size','industry','source','last_interaction_date')


def blank(value):
    """Return True for missing, None, or whitespace-only input; preserve 0 as nonblank.

    Inputs: value: Any
    Output: bool
    """
    return value is None or not str(value).strip()


def clean(value):
    """Normalize CSV cell content to a stripped string; missing values become empty strings.

    Inputs: value: Any
    Output: str
    """
    return '' if blank(value) else str(value).strip()


def positive_company_size(value):
    """Parse an employee count; reject negative, zero, fractional, and nonnumeric sizes.

    Inputs: value: Any
    Output: int | None
    """
    if blank(value):
        return None
    # Approximate employee counts are allowed, but a valid numeric count must be positive.
    try:
        number = float(str(value).replace(',', '').strip())
    except ValueError:
        return None
    if not math.isfinite(number) or number <= 0 or not number.is_integer():
        return None
    return int(number)


def validate_config(config):
    """Validate scoring weights, recency ranges, decision thresholds, and optional exclusions. Raises ValueError for invalid policies.

    Inputs: config: dict
    Output: None
    """
    r = config['rubric']
    w1, w2, w3 = (float(r[k]) for k in ('source_weight', 'recency_weight', 'company_size_weight'))
    if min(w1, w2, w3) <= 0 or abs(w1 + w2 + w3 - 1) > 1e-8:
        raise ValueError('Source + recency + company size weights must sum to 1 and all be positive')
    if not 0 <= float(r['qualification_threshold_10']) <= 10:
        raise ValueError('Qualification threshold must be between 2 and 10')
    if r.get('review_floor_10') is not None and not 0 <= float(r['review_floor_10']) < float(r['qualification_threshold_10']):
        raise ValueError('review_floor_10 must be below qualification threshold')
    if float(r.get('review_margin_10', 0)) < 0:
        raise ValueError('review_margin_10 cannot be negative')
    max_age = r.get('max_qualification_age_days')
    if max_age is not None and (isinstance(max_age, bool) or not isinstance(max_age, int) or max_age < 0):
        raise ValueError('max_qualification_age_days must be a nonnegative integer or null')
    if any(not 1 <= int(v) <= 5 for v in r['source_scores'].values()):
        raise ValueError('Source scores must be 1..5')
    # Employee-size fit is a proposed ICP assumption, not a discovered customer requirement.
    size_bands = r['company_size_bands']
    size_limits = [b['max_employees'] for b in size_bands]
    if (not size_bands or size_limits[-1] is not None or
            any(type(n) is not int or n < 1 for n in size_limits[:-1]) or
            size_limits[:-1] != sorted(set(size_limits[:-1]))):
        raise ValueError('company_size_bands must have increasing positive limits, ending in null')
    if any(not isinstance(b['score_10'], (int, float)) or
           not 0 <= b['score_10'] <= 10 for b in size_bands):
        raise ValueError('company-size scores must be 0..10')
    # Evaluate age in DAYS, not by calendar year: a 240-day lead is "less recent"
    # regardless of whether the evaluation crosses January 1.
    bands = r['recency_day_bands']
    limits = [band['max_days'] for band in bands]
    if (not bands or limits[-1] is not None or
            any(not isinstance(n, int) or isinstance(n, bool) or n < 0 for n in limits[:-1]) or
            limits[:-1] != sorted(set(limits[:-1]))):
        raise ValueError('recency_day_bands must end with null and have increasing day limits')
    scores = [b['score_10'] for b in bands]
    if any(not isinstance(v, (int, float)) or isinstance(v, bool) or not 0 <= v <= 10 for v in scores):
        raise ValueError('Recency scores must be between 0 and 10')
    if any(a < b for a, b in zip(scores, scores[1:])):
        raise ValueError('Recency scores must not increase with age')
    categories = [b['category'] for b in bands]
    if len(set(categories)) != len(categories):
        raise ValueError('Each age category must have a unique name')
    # Age-specific thresholds are decision thresholds, not additional score points.
    for category, cutoff in r.get('age_action_thresholds_10', {}).items():
        if category not in categories or not 0 <= float(cutoff) <= 10:
            raise ValueError(f'Invalid action threshold for {category}')
    for key, entry in r['exclusions'].items():
        if entry['enabled'] and (entry.get('value') is None and not entry.get('values')):
            raise ValueError(f'Enabled exclusion {key} has no configured value')


def qualify(row, config, as_of, lead_id):
    """Validate a lead, calculate the 50/30/20 score out of 10, apply exactly one of QUALIFIED/REVIEW/REJECTED, and return a reporting record with reasons, flags, and outreach eligibility. No API calls are made.

    Inputs: row: dict, config: dict, as_of: date, lead_id: str
    Output: dict
    """
    rules = config['rubric']
    lead = {k: clean(row.get(k)) for k in FIELDS}
    flags = []
    if not lead['name']: flags.append('missing_lead_name')
    if not lead['company']: flags.append('missing_company_name')
    if not lead['company_size']: flags.append('missing_company_size')
    size = positive_company_size(lead['company_size'])
    if lead['company_size'] and size is None: flags.append('invalid_company_size')
    if not lead['industry']: flags.append('missing_industry')
    raw_source = lead['source']
    normalized = rules.get('source_aliases', {}).get(raw_source, raw_source)
    if not raw_source: flags.append('missing_source')
    elif normalized not in rules['source_scores']: flags.append('unknown_source')
    source_score = rules['source_scores'].get(normalized)
    raw_date = lead['last_interaction_date']
    age_days = None
    if not raw_date:
        flags.append('missing_interaction_date')
    else:
        try:
            date = dt.date.fromisoformat(raw_date)
            if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', raw_date):
                raise ValueError('not ISO date')
            age_days = (as_of - date).days
            if age_days < 0:
                flags.append('future_interaction_date')
                age_days = None
        except ValueError:
            flags.append('invalid_interaction_date')
    # Dates are evaluated relative to --as-of; the same rules work in 2026,
    # 2027, or any future year. Never hardcode year-specific classification.
    recency_10 = None
    recency_period = None
    if age_days is not None:
        band = next(b for b in rules['recency_day_bands']
                    if b['max_days'] is None or age_days <= b['max_days'])
        recency_10 = band['score_10']
        recency_period = band['category']
    # Three independent factors sum to 100%: source 50%, recency 30%, size 20%.
    # Company-size bands are hypothetical ICP preferences, configured in config.yaml.
    sw, rw, cw = (float(rules[k]) for k in
                  ('source_weight', 'recency_weight', 'company_size_weight'))
    source_10 = 2 * source_score if source_score is not None else None
    recency_score = recency_10 / 2 if recency_10 is not None else None
    size_band = (next((b for b in rules['company_size_bands']
                       if b['max_employees'] is None or size <= b['max_employees']), None)
                 if size is not None else None)
    size_10 = size_band['score_10'] if size_band else None
    size_category = size_band['category'] if size_band else None
    known = sum(weight for score, weight in ((source_10, sw), (recency_10, rw), (size_10, cw))
                if score is not None)
    weighted = sum(score * weight for score, weight in
                   ((source_10, sw), (recency_10, rw), (size_10, cw)) if score is not None)
    # Missing values are not silently assigned zero. The displayed score is provisional,
    # and an incomplete score ALWAYS goes to REVIEW.
    provisional = weighted / known if known else None
    min_source, max_source = min(rules['source_scores'].values()), max(rules['source_scores'].values())
    min_size = min(b['score_10'] for b in rules['company_size_bands'])
    max_size = max(b['score_10'] for b in rules['company_size_bands'])
    min_full = (weighted + (sw * 2 * min_source if source_10 is None else 0)
                + (rw * min(b['score_10'] for b in rules['recency_day_bands']) if recency_10 is None else 0)
                + (cw * min_size if size_10 is None else 0))
    max_full = (weighted + (sw * 2 * max_source if source_10 is None else 0)
                + (rw * 10 if recency_10 is None else 0)
                + (cw * max_size if size_10 is None else 0))
    exclusions = rules['exclusions']
    exclusion_reasons = []
    industry_cfg = exclusions['unsupported_industries']
    if industry_cfg['enabled'] and lead['industry'] and lead['industry'].casefold() in [str(v).casefold() for v in industry_cfg['values']]:
        exclusion_reasons.append('unsupported_industry')
    for key, check in [('minimum_company_size', lambda s, v: s < v), ('maximum_company_size', lambda s, v: s > v)]:
        entry = exclusions[key]
        if entry['enabled'] and size is not None and check(size, int(entry['value'])):
            exclusion_reasons.append(key)
    # When an enabled business criterion cannot be evaluated, don't assume the lead passed it.
    eligibility_unknown = ((industry_cfg['enabled'] and not lead['industry']) or
                           ((exclusions['minimum_company_size']['enabled'] or exclusions['maximum_company_size']['enabled']) and size is None))
    threshold = float(rules['qualification_threshold_10'])
    lower = rules.get('review_floor_10')
    margin = float(rules.get('review_margin_10', 0))
    max_age = rules.get('max_qualification_age_days')
    action = 'manual_review'
    review_priority = None
    # DECISION MATRIX: exactly QUALIFIED / REVIEW / REJECTED.
    # Order matters: confirmed exclusions and incomplete critical fields take
    # precedence over scores. No guessed customer-fit criteria are applied.
    age_cutoff = rules.get('age_action_thresholds_10', {}).get(recency_period)
    historical = age_days is not None and max_age is not None and age_days > max_age
    # For stale records a higher/lower *group-specific* threshold can be
    # configured. It identifies candidates for careful RE-ENGAGEMENT, NOT
    # proof that a three-year-old inquiry indicates current purchasing intent.
    effective_threshold = (float(age_cutoff) if historical and age_cutoff is not None
                           and rules.get('allow_historical_reengagement_qualification', False)
                           else threshold)
    if exclusion_reasons:
        decision, reason = 'rejected', 'Confirmed business exclusion: ' + ', '.join(exclusion_reasons)
    elif not lead['name'] and not lead['company']:
        decision, reason = 'review', 'Missing both contact and company identity; enrich record'
    elif eligibility_unknown:
        decision, reason = 'review', 'Enabled business eligibility rule cannot be evaluated; verify missing values'
    elif source_score is None or recency_10 is None or size_10 is None:
        decision, reason = 'review', 'Required scoring input missing, unknown, or invalid; provisional score only'
    elif 'invalid_company_size' in flags and rules.get('invalid_company_size_review', False):
        decision, reason = 'review', 'Invalid company size requires human correction'
    elif historical and not rules.get('allow_historical_reengagement_qualification', False):
        decision, reason = 'review', 'Last interaction exceeds freshness policy; revalidate interest'
    elif provisional >= effective_threshold:
        if historical:
            decision, reason = 'qualified', (f'Meets {recency_period} re-engagement threshold '
                                             f'{effective_threshold:g}/10; historic interest only, current intent unverified')
        else:
            decision, reason = 'qualified', f'Meets recent qualification threshold {threshold:g}/10'
    elif lower is not None and provisional < float(lower):
        # A soft rejection can be reconsidered after NEW engagement arrives.
        # It is not a statement that the contact should never be contacted.
        decision, reason = 'rejected', f'Score below configured low-priority cutoff {float(lower):g}/10'
    else:
        decision, reason = 'review', f'Score below applicable threshold {effective_threshold:g}/10 but not low enough to reject'
    if (abs(known - 1) < 1e-9 and margin and decision == 'qualified'
            and abs(provisional - effective_threshold) <= margin):
        decision, reason = 'review', 'Near applicable decision threshold; human review required'

    if decision == 'qualified':
        if historical:
            action = 'prepare_reengagement_draft_for_human_approval'
            review_priority = 'high'  # Prioritize review of these *drafts*; not active purchase intent.
            flags.append('historical_interest_not_current_intent')
        else:
            action = 'prepare_outreach_draft'
    elif decision == 'rejected':
        action = 'exclude_from_outreach'
    elif historical:
        action = 'manual_historical_review'
        review_priority = 'medium' if provisional is not None and provisional >= float(lower or 0) else 'low'
    else:
        action = 'manual_review'
        review_priority = 'medium'
    if historical and decision != 'qualified':
        flags.append('stale_interaction')
    # Decision flags summarize WHY the rule chose one of the three outcomes.
    # Validation flags are different: they describe data errors or limitations.
    # Keeping both avoids treating a low-scoring but valid lead as malformed.
    decision_flags = []
    if exclusion_reasons:
        decision_flags.append('confirmed_business_exclusion')
    elif decision == 'qualified':
        decision_flags.append('age_group_threshold_met' if historical else 'recent_threshold_met')
    elif decision == 'rejected':
        decision_flags.append('below_rejection_floor')
    else:
        decision_flags.append('requires_manual_review')
    if historical:
        decision_flags.append('historical_interaction')
    if source_score is None or recency_10 is None or size_10 is None:
        decision_flags.append('incomplete_scoring_data')

    # Build a human-readable audit trail. All numeric contributions come from
    # the deterministic scoring rules, not from LLM-generated explanations.
    # Company size now contributes 20% using the ASSUMED ICP bands.
    # Industry remains informational until confirmed target verticals are known.
    priority = ('HIGH' if decision == 'qualified' else
                'MEDIUM' if decision == 'review' else 'LOW')
    explanation = ['Reasoning:']
    if source_10 is not None:
        explanation.append(
            f'  - Lead source ({normalized}) scores {source_10:g}/10; '
            f'{sw:.0%} weight contributes +{source_10 * sw:.2f} points'
        )
    else:
        explanation.append('  - Lead source missing or unrecognized; verify before qualification')
    if recency_10 is not None:
        explanation.append(
            f'  - Last interaction {age_days} days ago ({recency_period}): '
            f'{recency_10:g}/10; {rw:.0%} weight contributes +{recency_10 * rw:.2f} points'
        )
    else:
        explanation.append('  - Interaction date missing or invalid; recency cannot be scored')
    if size_10 is not None:
        explanation.append(
            f'  - Company size ({size}) fits assumed {size_category} segment: '
            f'{size_10:g}/10; {cw:.0%} weight contributes +{size_10 * cw:.2f} points'
        )
    else:
        explanation.append('  - Company size missing or invalid; size fit cannot be scored')
    explanation.append(f'  - Industry ({lead["industry"] or "unknown"}) is informational; +0 points')
    if historical:
        explanation.append(
            '  - Historical interaction: prior interest is not proof of current '
            'intent; any re-engagement draft requires human approval'
        )
    if flags:
        explanation.append('  - Flags: ' + ', '.join(flags))
    if exclusion_reasons:
        explanation.append('  - Exclusions: ' + ', '.join(exclusion_reasons))
    if abs(known - 1) < 1e-9:
        explanation.append(
            f'  - Total: {weighted:.2f}/10, priority {priority} '
            f'(applicable threshold {effective_threshold:g}/10)'
        )
    elif known:
        explanation.append(
            f'  - Provisional total: {provisional:.2f}/10 from {known:.0%} '
            'available weight; priority MEDIUM pending missing data'
        )
    else:
        explanation.append('  - Total: unavailable; priority MEDIUM pending missing data')
    explanation.append(f'  - Decision: {decision.upper()} — {reason}')
    explanation.append(f'  - Recommended action: {action}')
    reason = '\n'.join(explanation)
    return {
        'lead_id': lead_id, **lead, 'normalized_source': normalized,
        'days_since_interaction': age_days, 'recency_period': recency_period, 'source_score_5': source_score,
        'recency_score_5': recency_score, 'source_score_10': source_10, 'recency_score_10': recency_10, 'company_size_score_10': size_10, 'company_size_segment': size_category,
        'score_10': round(provisional, 4) if provisional is not None else None,
        'weighted_data_completeness_pct': round(100 * known, 2),
        'possible_full_score_min_10': round(min_full, 4),
        'possible_full_score_max_10': round(max_full, 4),
        'decision': decision, 'reasoning': reason, 'recommended_action': action,
        'review_priority': review_priority, 'priority': priority, 'decision_flags': decision_flags, 'validation_flags': flags,
        'exclusion_reasons': exclusion_reasons, 'priority_rank': None,
        'outreach_message': None, 'outreach_source': None, 'outreach_error': None,
        'outreach_status': 'not_eligible_for_outreach' if decision != 'qualified' else 'pending'
    }
