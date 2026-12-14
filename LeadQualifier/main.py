"""Lead Intelligence System CLI. Standard-library only."""
import argparse
import csv
import datetime as dt
import json
import hashlib
import logging
import sys
from collections import Counter
from logging.handlers import RotatingFileHandler
from pathlib import Path

from outreach import load_env, generate_batch_outreach
from scoring import qualify, validate_config, FIELDS

BASE=Path(__file__).resolve().parent
LOG=logging.getLogger('leadqualifier')


def configure_logging(folder):
    """Create rotating execution/error logs and a console handler for observable CLI runs.

    Inputs: folder: Path
    Output: None
    """
    folder.mkdir(parents=True,exist_ok=True)
    LOG.setLevel(logging.INFO)
    LOG.handlers.clear()
    fmt=logging.Formatter('%(asctime)s %(levelname)-7s %(message)s')
    for filename,level in [('execution.log',logging.INFO),('errors.log',logging.WARNING)]:
        h=RotatingFileHandler(folder/filename,maxBytes=2_000_000,backupCount=2,encoding='utf-8')
        h.setLevel(level);h.setFormatter(fmt);LOG.addHandler(h)
    h=logging.StreamHandler(sys.stdout);h.setFormatter(fmt);h.setLevel(logging.INFO);LOG.addHandler(h)


def read_csv(path):
    """Read UTF-8 CSV rows, require the expected input columns, and return normalized dictionary records.

    Inputs: path: Path
    Output: list[dict]
    """
    with path.open('r',newline='',encoding='utf-8-sig') as stream:
        reader=csv.DictReader(stream)
        if not reader.fieldnames: raise ValueError('CSV must have a header row')
        missing=set(FIELDS)-set(reader.fieldnames)
        if missing: raise ValueError('Missing required CSV columns: '+', '.join(sorted(missing)))
        return list(reader)


def export_csv(path,leads):
    """Write a full scored-lead CSV with human-readable reasoning, priority, flags, and outreach metadata.

    Inputs: path: Path, leads: list[dict]
    Output: None
    """
    keys=['record_id','lead_id',*FIELDS,'normalized_source','days_since_interaction','recency_period','source_score_5','recency_score_5',
          'source_score_10','recency_score_10','company_size_score_10','company_size_segment','score_10','weighted_data_completeness_pct','possible_full_score_min_10','possible_full_score_max_10',
          'decision','priority','reasoning','recommended_action','review_priority','decision_flags','validation_flags','exclusion_reasons','priority_rank','outreach_message','outreach_source','outreach_error','outreach_status']
    with path.open('w',newline='',encoding='utf-8-sig') as stream:
        writer=csv.DictWriter(stream,fieldnames=keys,extrasaction='ignore')
        writer.writeheader()
        for lead in leads:
            item={**lead,'validation_flags':'; '.join(lead['validation_flags']),
                  'exclusion_reasons':'; '.join(lead['exclusion_reasons']),
                  'decision_flags':'; '.join(lead.get('decision_flags',[]))}
            writer.writerow(item)


def run(input_path,output_dir,settings_path,config_path,as_of,mode):
    """Run the end-to-end batch: load policies, score every row, rank qualified leads, create outreach drafts, and save CSV/JSON summary reports.

    Inputs: input_path: Path, output_dir: Path, settings_path: Path, config_path: Path, as_of: date, mode: str
    Output: dict
    """
    config=json.loads(config_path.read_text(encoding='utf-8')) # JSON is valid YAML (no dependency needed)
    validate_config(config)
    settings=json.loads(settings_path.read_text(encoding='utf-8'))
    rows=read_csv(input_path)
    LOG.info('Run started: %s leads; evaluation_date=%s',len(rows),as_of)
    leads=[]
    # Optional input lead_id is a business identifier. Repeated IDs must be flagged;
    # record_id is a separate deterministic per-row insertion identifier.
    supplied_ids = Counter((row.get('lead_id') or '').strip() for row in rows if (row.get('lead_id') or '').strip())
    for i,row in enumerate(rows,1):
        source_id = (row.get('lead_id') or '').strip()
        lead_id = source_id or f'L{i:05}'
        # ID uses row number plus content hash, stable across identical reruns.
        record_id = f'R{i:05}-' + hashlib.sha256(json.dumps(row,sort_keys=True).encode()).hexdigest()[:10]
        duplicate = bool(source_id and supplied_ids[source_id] > 1)
        try:
            lead = qualify(row,config,as_of,lead_id)
            lead['record_id'] = record_id
            if duplicate:
                # Duplicate business IDs cannot be reliably matched to unique LLM drafts.
                lead['validation_flags'].append('duplicate_lead_id')
                lead['decision_flags'].append('requires_manual_review')
                lead['decision'] = 'review'
                lead['priority'] = 'MEDIUM'
                lead['priority_rank'] = None
                lead['recommended_action'] = 'deduplicate_lead_id_before_outreach'
                lead['outreach_status'] = 'not_eligible_for_outreach'
                lead['reasoning'] += '\n  - Decision override: REVIEW — duplicate input lead_id; deduplicate before outreach'
            leads.append(lead)
        except Exception as exc:
            LOG.exception('Unexpected lead scoring error at input row %s',i+1)
            # Fail this single row safely. An invalid record must not cancel the rest of the batch.
            leads.append({'record_id':record_id,'lead_id':lead_id, **{k:(row.get(k) or '') for k in FIELDS},'score_10':None,'decision':'review','reasoning':'Unexpected row processing error',
                          'validation_flags':['row_processing_error'],'decision_flags':['requires_manual_review'],'exclusion_reasons':[],
                          'priority_rank':None,'recommended_action':'manual_review','review_priority':None,'priority':'MEDIUM',
                          'outreach_message':None,'outreach_source':None,
                          'outreach_error':str(type(exc).__name__),'outreach_status':'not_eligible_for_outreach'})
    # The sales queue contains only QUALIFIED records. Historical qualification
    # means eligible for a *human-approved re-engagement draft*, never proof of intent.
    qualified=sorted((x for x in leads if x['decision']=='qualified'),key=lambda x:(-x['score_10'],x['lead_id']))
    for rank,lead in enumerate(qualified,1): lead['priority_rank']=rank
    stats=generate_batch_outreach(qualified,mode,settings,config['llm'])
    decisions=Counter(x['decision'] for x in leads)
    reasons=Counter(reason for x in leads if x['decision']=='rejected' for reason in (x.get('exclusion_reasons') or [x['reasoning']]))
    flags=Counter(flag for x in leads for flag in x['validation_flags'])
    summary={'total_processed':len(leads),'qualified_count':decisions['qualified'],
             'review_count':decisions['review'],'rejected_count':decisions['rejected'],
             'qualified_pct':round(100*decisions['qualified']/len(leads),2) if leads else 0,
             'evaluation_date':as_of.isoformat(),'outreach_mode':mode,'llm_batches':stats['batches'],
             'llm_messages':stats['llm_messages'],'fallback_messages':stats['fallback_messages'],
             'outreach_batch_failures':stats['failures'],'common_rejection_reasons':reasons.most_common(5),
             'validation_flag_counts':dict(flags),'rubric':{'source_weight':config['rubric']['source_weight'],
             'recency_weight':config['rubric']['recency_weight'],'company_size_weight':config['rubric']['company_size_weight'],'company_size_bands':config['rubric']['company_size_bands'],'qualification_threshold_10':config['rubric']['qualification_threshold_10'],
             'review_floor_10':config['rubric']['review_floor_10'],
             'max_qualification_age_days':config['rubric']['max_qualification_age_days'],
             'recency_day_bands':config['rubric']['recency_day_bands'],
             'age_action_thresholds_10':config['rubric']['age_action_thresholds_10']},
             'message_source_counts':dict(Counter(x['outreach_source'] or 'none' for x in leads)),
             'flagged_lead_ids':[x['lead_id'] for x in leads if x['validation_flags']],
             'disqualified_lead_ids':[x['lead_id'] for x in leads if x['decision']=='rejected'],
             'sample_decisions':[{'lead_id':x['lead_id'],'decision':x['decision'],'score_10':x.get('score_10'),'reasoning':x['reasoning']} for x in (leads[:3]+[x for x in leads if x['validation_flags']][:2])[:5]],
             'sample_outreach_messages':[{'lead_id':x['lead_id'],'message':x['outreach_message'],'source':x['outreach_source']} for x in qualified[:5]],
             'limitations':['Three scored factors: source, recency, and company size. Industry is informational.',
                            'Size-fit ranges, weights, and thresholds are assumed ICP hypotheses without conversion outcomes.',
                            'No contact coordinates in input; messages are drafts, not sent.',
                            'No automatic email/Teams alerting; inspect logs and exit status.',
                            'Below the configured low-score cutoff leads are rejected; middle-band leads require review.',
                            'Historical qualified means re-engagement draft candidate, not current sales readiness.']}
    output_dir.mkdir(parents=True,exist_ok=True)
    export_csv(output_dir/'lead_report.csv',leads)
    (output_dir/'lead_report.json').write_text(json.dumps({'summary':summary,'priority_queue':[x['lead_id'] for x in qualified],
                                                           'flagged_leads':[x['lead_id'] for x in leads if x['validation_flags']],
                                                           'disqualified_leads':[x['lead_id'] for x in leads if x['decision']=='rejected'],
                                                           'leads':leads},indent=2,ensure_ascii=False,default=str),encoding='utf-8')
    (output_dir/'summary.json').write_text(json.dumps(summary,indent=2),encoding='utf-8')
    LOG.info('Completed: %s total | %s qualified | %s review | %s rejected | %s outreach batch failures',len(leads),decisions['qualified'],decisions['review'],decisions['rejected'],stats['failures'])
    LOG.info('Reports saved to %s',output_dir.resolve())
    return summary


def main():
    """Parse command-line parameters, load .env, run the pipeline, and return a process exit code (0 success, 2 outreach fallback, 1 fatal error).

    Inputs: CLI arguments
    Output: int
    """
    parser=argparse.ArgumentParser(description='Batch Lead Intelligence System: scoring + personalized outreach')
    parser.add_argument('--input',default='leads.csv',help='CSV path')
    parser.add_argument('--config',default='config.yaml',help='Configuration path (JSON-compatible YAML)')
    parser.add_argument('--settings',default='outreach_settings.json')
    parser.add_argument('--output-dir',default='output')
    parser.add_argument('--as-of',default=None,help='YYYY-MM-DD reference date; default today')
    parser.add_argument('--outreach',choices=['template','llm'],default='template')
    args=parser.parse_args()
    configure_logging(BASE/'logs')
    load_env(BASE/'.env')
    try:
        reference_date=dt.date.fromisoformat(args.as_of) if args.as_of else dt.date.today()
        summary=run(Path(args.input),Path(args.output_dir),Path(args.settings),Path(args.config),reference_date,args.outreach)
        if summary['outreach_batch_failures']:
            LOG.warning('Run completed with outreach fallbacks; check logs/errors.log')
            return 2  # nonzero for schedulers, outputs still saved
        return 0
    except (ValueError,OSError,KeyError,TypeError,json.JSONDecodeError) as exc:
        LOG.exception('Run failed: %s',type(exc).__name__)
        return 1

if __name__=='__main__':
    raise SystemExit(main())
