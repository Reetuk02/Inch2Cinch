"""Batch outreach with retries, structured output validation and safe fallback."""
import json
import logging
import os
import random
import time
from urllib import request, error

LOG = logging.getLogger('leadqualifier')


def load_env(path):
    """Load local KEY=VALUE settings into environment variables if not already set; never log secrets.

    Inputs: path: Path
    Output: None
    """
    if path.exists():
        for line in path.read_text(encoding='utf-8').splitlines():
            line = line.strip()
            if line and not line.startswith('#') and '=' in line:
                k, v = line.split('=', 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def template_message(lead, settings, index=0):
    """Produce a fact-grounded outreach draft with one of three wording variations; use cautious re-engagement wording for older leads.

    Inputs: lead: dict, settings: dict, index: int = 0
    Output: str
    """
    name, company = lead.get('name','').strip(), lead.get('company','').strip()
    greeting = f'Hi {name},' if name else 'Hello,'
    product = settings.get('product_name','our offering')
    value = settings.get('value_proposition','We would be happy to explain what our team offers.')
    cta = settings.get('call_to_action','Would a short conversation be useful?')
    sender = settings.get('sender_name','Sales Team')
    source = lead.get('normalized_source') or lead.get('source','')
    # Do NOT thank someone as if they just acted when their interaction is old.
    stale = lead.get('days_since_interaction') is not None and lead['days_since_interaction'] > 240
    engagement = {'Inbound demo request':'Thank you for requesting a product demo.',
                  'Webinar attendee':'Thank you for joining our webinar.',
                  'Content download':'Thank you for your interest in our content.'}.get(source,'')
    if stale:
        engagement = 'We connected previously, and I wanted to check whether this is still relevant.'
    subject = f' your team at {company}' if company else ' you'
    variants = [
        f'{greeting}\n\n{engagement} I wanted to share how {product} might be relevant to{subject}. {value}\n\n{cta}\n\nBest,\n{sender}',
        f'{greeting}\n\n{engagement} I am reaching out to introduce {product} to{subject}. {value}\n\n{cta}\n\nRegards,\n{sender}',
        f'{greeting}\n\n{engagement} Would you be interested in exploring whether {product} is useful for{subject}? {value}\n\n{cta}\n\nThanks,\n{sender}'
    ]
    return ' '.join(variants[index % 3].split()).replace(' Best,', '\n\nBest,').replace(' Regards,','\n\nRegards,').replace(' Thanks,','\n\nThanks,')


def _retry_after(headers):
    """Read and cap the HTTP Retry-After delay in seconds; return None for missing/invalid values.

    Inputs: headers: Mapping
    Output: float | None
    """
    try:
        value = headers.get('Retry-After')
        return min(30.0, max(0.0, float(value))) if value else None
    except (ValueError, TypeError, AttributeError):
        return None


def _call_batch(leads, settings, llm_config, batch_id):
    """Send one synchronous API request for a batch of qualified leads. Validate returned lead IDs/messages, retry transient failures, and raise on exhausted/nonretryable failures.

    Inputs: leads: list[dict], settings: dict, llm_config: dict, batch_id: int
    Output: dict[str, str]
    """
    key = os.getenv('LLM_API_KEY','')
    model = os.getenv('LLM_MODEL','')
    url = os.getenv('LLM_CHAT_URL','')
    if not key or not model or not url:
        raise RuntimeError('Missing LLM_API_KEY, LLM_MODEL or LLM_CHAT_URL')
    if not url.startswith('https://'):
        raise RuntimeError('LLM_CHAT_URL must use HTTPS')
    facts = [{k: lead.get(k,'') for k in ('lead_id','name','company','company_size','industry','normalized_source','last_interaction_date','days_since_interaction','recency_period','recommended_action')} for lead in leads]
   
    payload = {
        "model": model,
        "temperature": 0.3,
        "max_tokens": int(
            llm_config.get("max_response_tokens", 2600)
        ),
        "response_format": {"type": "json_object"},
        "messages": [
            {
                "role": "system",
                "content": (
                    "You write personalized first-outreach DRAFTS. "
                    "Return one valid JSON object with this structure: "
                    '{"messages": ['
                    '{"lead_id": "...", "message": "...", "variant": 1}'
                    "]}. "
                    "Return one message for every requested lead_id. "
                    "Use 2-3 varied message structures. "
                    "Use only verified lead and product facts. "
                    "Never invent company needs, buying intent, "
                    "meetings, product capabilities, or conversion outcomes. "
                    "Do not calculate qualification scores, decisions, "
                    "priority levels, or business reasoning. "
                    "For interactions over 240 days old, write a cautious RE-ENGAGEMENT draft; do not imply recent interest, a recent demo request, or current buying intent. "
                    "Keep each message under 120 words. "
                    "Include a greeting and clear call to action."
                )
            },
            {
                "role": "user",
                "content": json.dumps(
                    {"offering": settings, "leads": facts},
                    ensure_ascii=False
                )
            }
        ]
    }

    attempts = int(llm_config.get('max_attempts',3))
    timeout = float(llm_config.get('timeout_seconds',30))
    backoff = float(llm_config.get('backoff_seconds',1))
    for attempt in range(1, attempts+1):
        req = request.Request(url, data=json.dumps(payload).encode('utf-8'),
                              headers={'Authorization': f"Bearer {key}",
                                        "Content-Type": "application/json",
                                        "Accept": "application/json",
                                        "User-Agent": "LeadQualifier/1.0"
                                    }, method='POST')
        try:

            with request.urlopen(req,timeout=timeout) as resp:
                body = json.load(resp)
            content = body['choices'][0]['message']['content']
            parsed = json.loads(content)
            items = parsed['messages']
            if not isinstance(items,list): raise ValueError('messages is not a list')
            found = {}
            allowed = {x['lead_id'] for x in leads}
            for item in items:
                lid, msg = item['lead_id'], item['message']
                if lid not in allowed or lid in found or not isinstance(msg,str) or not msg.strip():
                    raise ValueError('Invalid, duplicate or unknown message entry')
                if len(msg.split()) > 150:
                    raise ValueError('LLM message too long')
                found[lid] = msg.strip()
            if set(found) != allowed:
                raise ValueError('LLM batch missing some lead IDs')
            return found
        except error.HTTPError as exc:
            retryable = exc.code in (408,409,425,429) or 500 <= exc.code <= 599
            if not retryable:
                raise RuntimeError(f'Non-retryable LLM HTTP {exc.code}') from None
            problem = f'LLM HTTP {exc.code}'
            delay = _retry_after(exc.headers)
        except (error.URLError,TimeoutError,ConnectionError) as exc:
            problem, delay = f'LLM connection/timeout {type(exc).__name__}',None
        except (ValueError,TypeError,KeyError,IndexError,json.JSONDecodeError) as exc:
            problem, delay = f'Invalid LLM response: {type(exc).__name__}',None
        if attempt >= attempts:
            raise RuntimeError(f'{problem}; attempts exhausted ({attempts})')
        wait = delay if delay is not None else min(30,backoff * (2 ** (attempt-1)))
        LOG.warning('Batch %s attempt %s/%s failed: %s. Retrying in %.1fs',batch_id,attempt,attempts,problem,wait)
        time.sleep(wait)
    raise RuntimeError('Unexpected batch retry exit')


def generate_batch_outreach(qualified, mode, settings, llm_config):
    """Mutate qualified leads in place with LLM or template drafts. On batch failures use template fallbacks and return batch/message/failure counters.

    Inputs: qualified: list[dict], mode: str, settings: dict, llm_config: dict
    Output: dict
    """
    batch_size=int(llm_config.get('batch_size',10))
    if batch_size<1: raise ValueError('llm.batch_size must be positive')
    stats={'batches':0,'llm_messages':0,'fallback_messages':0,'failures':0}
    for start in range(0,len(qualified),batch_size):
        batch=qualified[start:start+batch_size]
        bid=start//batch_size+1
        stats['batches']+=1
        LOG.info('Outreach batch %s: %s leads, mode=%s',bid,len(batch),mode)
        messages={}
        problem=None
        if mode=='llm':
            if start and llm_config.get('inter_batch_delay_seconds', 0):
                time.sleep(float(llm_config['inter_batch_delay_seconds']))
            try:
                messages=_call_batch(batch,settings,llm_config,bid)
            except Exception as exc:
                problem=f'{type(exc).__name__}: {exc}'
                stats['failures']+=1
                LOG.error('Batch %s fallback: %s',bid,problem)
        for i,lead in enumerate(batch):
            msg=messages.get(lead['lead_id'])
            if msg:
                lead['outreach_message']=msg
                lead['outreach_source']='llm'
                stats['llm_messages']+=1
            else:
                lead['outreach_message']=template_message(lead,settings,start+i)
                lead['outreach_source']='template_fallback' if mode=='llm' else 'template'
                lead['outreach_error']=problem
                stats['fallback_messages']+=1
            lead['outreach_status']='draft_requires_human_approval'
    return stats
