import datetime as dt
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from urllib.error import HTTPError

from scoring import qualify, validate_config
from main import run
from outreach import generate_batch_outreach

BASE=Path(__file__).resolve().parent
CONFIG=json.loads((BASE/'config.yaml').read_text())
DATE=dt.date(2026,10,31)

def row(**kw):
    d={'name':'Asha','company':'Acme','company_size':'125','industry':'Manufacturing',
       'source':'Inbound demo request','last_interaction_date':'2026-10-22'}
    d.update(kw)
    return d

class ScoringTests(unittest.TestCase):
    def test_recency_day_bands_and_boundaries(self):
        # Each age band is relative to the evaluation date, not to a year.
        cases = [(0,10,'very_recent'),(30,10,'very_recent'),
                 (31,8,'recent'),(90,8,'recent'),(91,6,'moderately_recent'),
                 (180,6,'moderately_recent'),(181,4,'less_recent'),
                 (240,4,'less_recent'),(241,3,'old'),(365,3,'old'),
                 (366,2,'older'),(730,2,'older'),(731,1,'historical'),
                 (1095,1,'historical'),(1096,0,'very_old')]
        for days,score,category in cases:
            with self.subTest(days=days):
                date=(DATE-dt.timedelta(days=days)).isoformat()
                result=qualify(row(last_interaction_date=date),CONFIG,DATE,'L1')
                self.assertEqual(result['recency_score_10'],score)
                self.assertEqual(result['recency_period'],category)
                self.assertAlmostEqual(result['score_10'],7 + score*.3)  # source 5 + size 2

    def test_age_action_priorities(self):
        recent=qualify(row(last_interaction_date=(DATE-dt.timedelta(days=240)).isoformat()),CONFIG,DATE,'1')
        self.assertEqual(recent['decision'],'qualified')
        self.assertEqual(recent['recommended_action'],'prepare_outreach_draft')
        old=qualify(row(last_interaction_date=(DATE-dt.timedelta(days=300)).isoformat()),CONFIG,DATE,'2')
        self.assertEqual(old['score_10'],7.9)
        self.assertEqual(old['decision'],'qualified')
        self.assertEqual(old['recommended_action'],'prepare_reengagement_draft_for_human_approval')
        low=qualify(row(source='Content download',last_interaction_date=(DATE-dt.timedelta(days=300)).isoformat()),CONFIG,DATE,'3')
        self.assertEqual(low['decision'],'rejected')
        self.assertEqual(low['recommended_action'],'exclude_from_outreach')
        historic=qualify(row(last_interaction_date='2024-01-15'),CONFIG,DATE,'4')
        self.assertEqual(historic['decision'],'qualified')
        self.assertEqual(historic['review_priority'],'high')

    def test_explanations_are_bulleted_and_fact_based(self):
        historical = qualify(row(name='Alice Chen', company='CloudScale AI',
                                 company_size='50', industry='SaaS',
                                 last_interaction_date='2024-01-15'), CONFIG, DATE, 'A1')
        reason = historical['reasoning']
        self.assertTrue(reason.startswith('Reasoning:\n  - '))
        self.assertIn('Company size (50) fits assumed small_business', reason)
        self.assertIn('Industry (SaaS) is informational', reason)
        self.assertIn('Total: 7.30/10, priority HIGH', reason)
        self.assertIn('Decision: QUALIFIED', reason)
        self.assertEqual(historical['priority'], 'HIGH')
        rejected = qualify(row(source='Content download', last_interaction_date='2024-01-15'), CONFIG, DATE, 'A2')
        self.assertIn('priority LOW', rejected['reasoning'])
        self.assertEqual(rejected['decision'], 'rejected')

    def test_source_rankings(self):
        for source,expected in CONFIG['rubric']['source_scores'].items():
            self.assertEqual(qualify(row(source=source),CONFIG,DATE,'L1')['source_score_5'],expected)

    def test_missing_date_and_source_review(self):
        a=qualify(row(last_interaction_date=''),CONFIG,DATE,'L1')
        self.assertEqual(a['decision'],'review')
        self.assertEqual(a['weighted_data_completeness_pct'],70)
        self.assertEqual(a['score_10'],10)
        b=qualify(row(source=''),CONFIG,DATE,'L2')
        self.assertEqual(b['weighted_data_completeness_pct'],50)
        self.assertEqual(b['decision'],'review')

    def test_names_and_data_quality(self):
        self.assertEqual(qualify(row(company=''),CONFIG,DATE,'1')['decision'],'qualified')
        self.assertEqual(qualify(row(name='',company=''),CONFIG,DATE,'1')['decision'],'review')
        x=qualify(row(company_size='-50'),CONFIG,DATE,'1')
        self.assertIn('invalid_company_size',x['validation_flags'])
        self.assertEqual(x['decision'],'review')
        self.assertIn('future_interaction_date',qualify(row(last_interaction_date='2027-01-01'),CONFIG,DATE,'1')['validation_flags'])
        self.assertIn('invalid_interaction_date',qualify(row(last_interaction_date='2026/10/01'),CONFIG,DATE,'1')['validation_flags'])
        self.assertIn('unknown_source',qualify(row(source='Website'),CONFIG,DATE,'1')['validation_flags'])

    def test_optional_business_exclusion(self):
        c=json.loads(json.dumps(CONFIG))
        c['rubric']['exclusions']['minimum_company_size']={'enabled':True,'value':200}
        validate_config(c)
        self.assertEqual(qualify(row(company_size='125'),c,DATE,'1')['decision'],'rejected')
        self.assertEqual(qualify(row(company_size=''),c,DATE,'1')['decision'],'review')

    def test_configurable_soft_rejection(self):
        c=json.loads(json.dumps(CONFIG));c['rubric']['review_floor_10']=5.0
        self.assertEqual(qualify(row(source='Content download',last_interaction_date='2026-10-20'),c,DATE,'1')['decision'],'qualified')
        self.assertEqual(qualify(row(source='Content download',last_interaction_date='2025-01-01'),c,DATE,'1')['decision'],'rejected')  # score below 5

    def test_historical_reengagement_threshold_reason_and_flags(self):
        # Historical demo requests can qualify for a CAUTIOUS draft, not current purchase intent.
        old = qualify(row(last_interaction_date='2024-01-15'), CONFIG, DATE, 'Alice')
        self.assertEqual(old['score_10'], 7.3)
        self.assertEqual(old['decision'], 'qualified')
        self.assertIn('current intent unverified', old['reasoning'])
        self.assertIn('historical_interest_not_current_intent',old['validation_flags'])
        self.assertIn('5.00 points', old['reasoning'])
        self.assertIn('historical', old['reasoning'])
        fresh = qualify(row(last_interaction_date=(DATE-dt.timedelta(days=240)).isoformat()), CONFIG, DATE, 'Fresh')
        self.assertEqual(fresh['decision'], 'qualified')
        stale = qualify(row(last_interaction_date=(DATE-dt.timedelta(days=241)).isoformat()), CONFIG, DATE, 'Stale')
        self.assertEqual(stale['decision'], 'qualified')  # 7.9 qualifies in old bucket

    def test_three_decisions_with_explanations_and_flags(self):
        # Three-way classification is a core product requirement.
        high = qualify(row(last_interaction_date='2024-01-15'), CONFIG, DATE, 'HIGH')
        mid = qualify(row(source='Referral', last_interaction_date='2024-01-15'), CONFIG, DATE, 'MID')
        low = qualify(row(source='Content download', last_interaction_date='2024-01-15'), CONFIG, DATE, 'LOW')
        self.assertEqual([high['decision'],mid['decision'],low['decision']],
                         ['qualified','review','rejected'])
        for result in [high,mid,low]:
            self.assertIn('  - Total:',result['reasoning'])
            self.assertIn('Recommended action:',result['reasoning'])
            self.assertIsInstance(result['validation_flags'],list)

    def test_historical_template_does_not_pretend_recent_request(self):
        from outreach import template_message
        old=qualify(row(last_interaction_date='2024-01-15'),CONFIG,DATE,'X')
        message=template_message(old,{'product_name':'Demo','sender_name':'Team'})
        self.assertIn('connected previously',message)
        self.assertNotIn('Thank you for requesting a product demo',message)

    def test_100_records_end_to_end_without_api(self):
        with tempfile.TemporaryDirectory() as tmp:
            result=run(BASE/'leads_100_synthetic.csv',Path(tmp),BASE/'outreach_settings.json',BASE/'config.yaml',DATE,'template')
            self.assertEqual(result['total_processed'],100)
            self.assertEqual(result['total_processed'],result['qualified_count']+result['review_count']+result['rejected_count'])
            report=json.loads((Path(tmp)/'lead_report.json').read_text())
            self.assertEqual(len(report['leads']),100)
            self.assertEqual(len(report['priority_queue']),result['qualified_count'])
            self.assertTrue(all(x['outreach_message'] for x in report['leads'] if x['decision']=='qualified'))

    @patch('outreach.time.sleep')
    @patch('outreach.request.urlopen')
    @patch.dict(os.environ,{'LLM_API_KEY':'fake','LLM_MODEL':'fake','LLM_CHAT_URL':'https://example.org/v1/chat/completions'})
    def test_batch_llm_retry_429_fallback(self,call,sleep):
        call.side_effect=HTTPError('https://example.org',429,'limited',{},None)
        q=[qualify(row(),CONFIG,DATE,f'L{i}') for i in range(1,22)]
        stats=generate_batch_outreach(q,'llm',{'product_name':'Example','call_to_action':'Connect?','sender_name':'Team'},CONFIG['llm'])
        self.assertEqual(stats['batches'],5)
        self.assertEqual(stats['fallback_messages'],21)
        self.assertEqual(stats['failures'],5)
        self.assertEqual(call.call_count,15)

    @patch('outreach.request.urlopen')
    @patch.dict(os.environ,{'LLM_API_KEY':'fake','LLM_MODEL':'fake','LLM_CHAT_URL':'https://example.org/v1/chat/completions'})
    def test_one_api_call_per_batch_and_payload_privacy(self,call):
        ids=['L1','L2']
        response=MagicMock()
        response.read.return_value=json.dumps({'choices':[{'message':{'content':json.dumps({'messages':[{'lead_id':i,'message':'Hi Asha, thanks for your interest.'} for i in ids]})}}]}).encode()
        call.return_value.__enter__.return_value=response
        q=[qualify(row(),CONFIG,DATE,i) for i in ids]
        q[0]['email']='secret@example.com'
        stats=generate_batch_outreach(q,'llm',{'product_name':'Example'},CONFIG['llm'])
        self.assertEqual(stats['llm_messages'],2)
        self.assertEqual(call.call_count,1)
        self.assertNotIn('secret@example.com',call.call_args.args[0].data.decode())


class AdditionalRobustnessTests(unittest.TestCase):
    """Unit/integration checks that do not use network access or paid Groq credits."""

    def test_missing_invalid_future_dates_and_negative_size(self):
        cases = [
            ('', 'missing_interaction_date'),
            ('2026-13-40', 'invalid_interaction_date'),
            ('2026/10/01', 'invalid_interaction_date'),
            ('2026-11-01', 'future_interaction_date'),
        ]
        for value, expected_flag in cases:
            with self.subTest(value=value):
                item = qualify(row(last_interaction_date=value), CONFIG, DATE, 'X')
                self.assertEqual(item['decision'], 'review')
                self.assertIn(expected_flag, item['validation_flags'])
        for bad in ('-50','0','fifty',''):
            with self.subTest(size=bad):
                item = qualify(row(company_size=bad), CONFIG, DATE, 'X')
                self.assertEqual(item['decision'], 'review')
                self.assertTrue(any('company_size' in flag for flag in item['validation_flags']))

    def test_missing_both_identity_fields(self):
        item = qualify(row(name='', company=''), CONFIG, DATE, 'X')
        self.assertEqual(item['decision'], 'review')
        self.assertIn('missing_lead_name', item['validation_flags'])
        self.assertIn('missing_company_name', item['validation_flags'])

    def test_size_weight_and_score_breakdown(self):
        item=qualify(row(company_size='50'),CONFIG,DATE,'X')
        self.assertEqual(item['company_size_score_10'],10)
        self.assertEqual(item['score_10'],10)
        self.assertIn('20% weight contributes +2.00 points',item['reasoning'])
        other=qualify(row(company_size='6000'),CONFIG,DATE,'Y')
        self.assertEqual(other['company_size_score_10'],2)
        self.assertEqual(other['score_10'],8.4)

    def test_duplicate_input_ids_are_quarantined(self):
        import csv
        with tempfile.TemporaryDirectory() as t:
            path=Path(t)/'input.csv'
            rows=[dict(row(),lead_id='CUSTOM-1'),dict(row(name='Second'),lead_id='CUSTOM-1'),
                  dict(row(name='Third'),lead_id='CUSTOM-2')]
            with path.open('w',encoding='utf-8',newline='') as fp:
                writer=csv.DictWriter(fp,fieldnames=['lead_id',*rows[0].keys()-{'lead_id'}] if False else
                                      ['lead_id','name','company','company_size','industry','source','last_interaction_date'])
                writer.writeheader();writer.writerows(rows)
            result=run(path,Path(t)/'out',BASE/'outreach_settings.json',BASE/'config.yaml',DATE,'template')
            data=json.loads((Path(t)/'out'/'lead_report.json').read_text())['leads']
            self.assertEqual(result['total_processed'],3)
            self.assertEqual([x['decision'] for x in data],['review','review','qualified'])
            self.assertEqual(len({x['record_id'] for x in data}),3)
            self.assertTrue(all('duplicate_lead_id' in x['validation_flags'] for x in data[:2]))
            self.assertFalse(any(x['outreach_message'] for x in data[:2]))

    @patch('outreach.time.sleep')
    @patch('outreach.request.urlopen')
    @patch.dict(os.environ,{'LLM_API_KEY':'dummy','LLM_MODEL':'dummy','LLM_CHAT_URL':'https://example.org/chat'})
    def test_malformed_json_recovers_with_retry(self,urlopen,sleep):
        import io
        class Response:
            def __init__(self, raw): self.raw=raw
            def __enter__(self): return self
            def __exit__(self,*args): return False
            def read(self,*args):return self.raw
        success=json.dumps({'choices':[{'message':{'content':json.dumps({'messages':[{'lead_id':'L1','message':'Hello, can we connect?'}]})}}]}).encode()
        urlopen.side_effect=[Response(json.dumps({'choices':[{'message':{'content':'not-json'}}]}).encode()), Response(success)]
        lead=qualify(row(),CONFIG,DATE,'L1')
        info=generate_batch_outreach([lead],'llm',{'product_name':'Example'},CONFIG['llm'])
        self.assertEqual((info['llm_messages'],info['failures']),(1,0))
        self.assertEqual(urlopen.call_count,2)
        self.assertEqual(sleep.call_count,1)

    @patch('outreach.LOG.error')
    @patch('outreach.time.sleep')
    @patch('outreach.request.urlopen')
    @patch.dict(os.environ,{'LLM_API_KEY':'dummy','LLM_MODEL':'dummy','LLM_CHAT_URL':'https://example.org/chat'})
    def test_exhausted_429_falls_back_and_logs(self,urlopen,sleep,log_error):
        urlopen.side_effect=HTTPError('https://example.org/chat',429,'rate limited',{'Retry-After':'0'},None)
        lead=qualify(row(),CONFIG,DATE,'L1')
        info=generate_batch_outreach([lead],'llm',{'product_name':'Example'},CONFIG['llm'])
        self.assertEqual((info['failures'],info['fallback_messages']),(1,1))
        self.assertEqual(lead['outreach_source'],'template_fallback')
        self.assertIn('429',lead['outreach_error'])
        self.assertTrue(log_error.called)

    def test_summary_has_sources_flags_and_examples(self):
        with tempfile.TemporaryDirectory() as t:
            result=run(BASE/'leads_testing.csv',Path(t),BASE/'outreach_settings.json',BASE/'config.yaml',DATE,'template')
            written=json.loads((Path(t)/'summary.json').read_text())
            self.assertEqual(written['total_processed'],20)
            self.assertEqual(sum(written[k] for k in ('qualified_count','review_count','rejected_count')),20)
            self.assertIn('message_source_counts',written)
            self.assertIn('flagged_lead_ids',written)
            self.assertTrue(3 <= len(written['sample_decisions']) <= 5)
            self.assertEqual(result['total_processed'],20)

if __name__=='__main__': unittest.main()
