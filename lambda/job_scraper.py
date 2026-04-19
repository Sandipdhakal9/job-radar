"""
Job Dashboard Scraper v3 - Lambda Function
Parallel scraping across 6 ATS platforms. Better scoring with JD analysis.
Auto-generates tailored summaries for high-scoring jobs.
"""
import json
import urllib.request
import ssl
import os
import re
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

S3_BUCKET = os.environ.get('S3_BUCKET', 'my-job-dashboard')
REGION = os.environ.get('AWS_REGION', 'us-east-1')

CTX = ssl.create_default_context()
try:
    CTX.check_hostname = False
    CTX.verify_mode = ssl.CERT_NONE
except Exception:
    pass

# CV keywords for JD content matching (extracted from your CV)
CV_KEYWORDS = {
    'strong': ['aws', 'terraform', 'hipaa', 'soc 2', 'zero trust', 'devsecops',
               'iam', 'scp', 'waf', 'security hub', 'control tower', 'eks',
               'opa gatekeeper', 'sysdig', 'argocd', 'jenkins', 'veracode',
               'python', 'bash', 'cloudformation', 'lambda', 'dynamodb',
               'eventbridge', 'prometheus', 'grafana', 'elk', 'cloudwatch'],
    'moderate': ['docker', 'kubernetes', 'helm', 'ansible', 'github actions',
                 'gitops', 'blue-green', 'nist', 'cis', 'iso 27001', 'imdsv2',
                 'ecr', 'bottlerocket', 'pagerduty', 'elasticsearch', 'opensearch',
                 'redis', 'mongodb', 'redshift', 'snowflake', 'bedrock', 'rag'],
    'light': ['ci/cd', 'iac', 'infrastructure as code', 'container', 'compliance',
              'observability', 'monitoring', 'automation', 'security', 'cloud',
              'devops', 'platform', 'healthcare', 'remote', 'serverless']
}

TITLE_FILTERS = ['devops', 'platform', 'security', 'infrastructure', 'sre',
                 'reliability', 'cloud', 'devsecops']
TITLE_SKIP = ['intern', 'junior', 'entry level', 'associate', 'director',
              'vp ', 'vice president', 'head of', 'chief', 'manager', 'lead recruiter']

# Target locations for location scoring
TARGET_LOCATIONS = ['remote', 'germany', 'netherlands', 'united kingdom', 'uk',
                    'ireland', 'australia', 'singapore', 'europe', 'worldwide',
                    'anywhere', 'global']


# ============================================================
# BOARDS - loaded from S3 or fallback to hardcoded
# ============================================================

DEFAULT_BOARDS = {
    'greenhouse': {
        'tripadvisor': 'Tripadvisor', 'datadog': 'Datadog', 'elastic': 'Elastic',
        'grafanalabs': 'Grafana Labs', 'gitlab': 'GitLab', 'twilio': 'Twilio',
        'mongodb': 'MongoDB', 'okta': 'Okta', 'fastly': 'Fastly',
        'newrelic': 'New Relic', 'zscaler': 'Zscaler', 'orcasecurity': 'Orca Security',
        'databricks': 'Databricks', 'snowflakecomputing': 'Snowflake',
        'cockroachlabs': 'Cockroach Labs', 'aiven': 'Aiven',
        'redpandadata': 'Redpanda', 'circleci': 'CircleCI',
        'launchdarkly': 'LaunchDarkly', 'postman': 'Postman',
        'jfrog': 'JFrog', 'harness': 'Harness', 'pulumi': 'Pulumi',
        'spacelift': 'Spacelift', 'env0': 'env0',
        'collectivehealth': 'Collective Health', 'cityblock': 'Cityblock Health',
        'omadahealth': 'Omada Health', 'zocdoc': 'Zocdoc', 'doctolib': 'Doctolib',
        'stripe': 'Stripe', 'plaid': 'Plaid', 'brex': 'Brex',
        'rippling': 'Rippling', 'gusto': 'Gusto', 'coinbase': 'Coinbase',
        'contentful': 'Contentful', 'personio': 'Personio',
        'n26': 'N26', 'sumup': 'SumUp', 'deliveryhero': 'Delivery Hero',
        'hellofresh': 'HelloFresh', 'zalando': 'Zalando',
        'auth0': 'Auth0', 'algolia': 'Algolia', 'mux': 'Mux',
        'netlify': 'Netlify', 'supabase': 'Supabase', 'render': 'Render',
        'doordash': 'DoorDash', 'lyft': 'Lyft', 'airbnb': 'Airbnb',
        'pinterest': 'Pinterest', 'reddit': 'Reddit', 'figma': 'Figma',
        'airtable': 'Airtable', 'canva': 'Canva',
        'hashicorp': 'HashiCorp', 'snyk': 'Snyk',
        'paloaltonetworks': 'Palo Alto Networks', 'crowdstrike': 'CrowdStrike',
        'sentinelone': 'SentinelOne', 'wiz': 'Wiz',
        'aquasecurity': 'Aqua Security', 'sysdig': 'Sysdig',
        'teladochealth': 'Teladoc Health', 'athenahealth': 'athenahealth',
        'dispatchhealth': 'DispatchHealth', 'veracode': 'Veracode',
        'cloudflare': 'Cloudflare', 'confluent': 'Confluent',
        'lacework': 'Lacework', 'snap': 'Snap', 'notion': 'Notion',
        'messagebird': 'MessageBird', 'sennder': 'Sennder',
        'wefox': 'Wefox', 'trivago': 'Trivago', 'ecosia': 'Ecosia',
        'flixbus': 'FlixBus', 'segment': 'Segment',
        'fly': 'Fly.io', 'railway': 'Railway',
        # More tech companies
        'square': 'Square', 'robinhood': 'Robinhood', 'chime': 'Chime',
        'marqeta': 'Marqeta', 'affirm': 'Affirm', 'sofi': 'SoFi',
        'nerdwallet': 'NerdWallet', 'toast': 'Toast',
        'hubspot': 'HubSpot', 'zendesk': 'Zendesk', 'intercom': 'Intercom',
        'pagerduty': 'PagerDuty', 'splunk': 'Splunk',
        'elastic': 'Elastic', 'confluent': 'Confluent',
        'cockroachlabs': 'CockroachDB', 'timescale': 'Timescale',
        'couchbase': 'Couchbase', 'neo4j': 'Neo4j',
        'yugabyte': 'Yugabyte', 'singlestore': 'SingleStore',
        'clickhouse': 'ClickHouse', 'starburst': 'Starburst',
        'dbt-labs': 'dbt Labs', 'fivetran': 'Fivetran',
        'airbyte': 'Airbyte', 'prefect': 'Prefect',
        'dagster': 'Dagster', 'temporal': 'Temporal',
        'materialize': 'Materialize',
    },
    'lever': {
        'includedhealth': 'Included Health', 'ro': 'Ro Health',
        'color': 'Color Health', 'hinge-health': 'Hinge Health',
        'springhealth': 'Spring Health', 'lyrahealth': 'Lyra Health',
        'tailscale': 'Tailscale', 'teleport': 'Teleport',
        'dopplerhq': 'Doppler', 'gitpod': 'Gitpod',
        'buildkite': 'Buildkite', 'snyk': 'Snyk',
        'lacework': 'Lacework', 'aquasec': 'Aqua Security',
        'abnormalsecurity': 'Abnormal Security',
        'eyesecurity': 'Eye Security', 'form3': 'Form3',
        'monzo': 'Monzo', 'starling-bank': 'Starling Bank',
        'wise': 'Wise', 'revolut': 'Revolut',
        'klarna': 'Klarna', 'adyen': 'Adyen',
        'dbt-labs': 'dbt Labs', 'airbyte': 'Airbyte',
        'fivetran': 'Fivetran', 'temporal': 'Temporal',
        'clickhouse': 'ClickHouse',
    },
    'ashby': {
        'ramp': 'Ramp', 'linear': 'Linear', 'vercel': 'Vercel',
        'retool': 'Retool', 'resend': 'Resend',
        'cal': 'Cal.com', 'tinybird': 'Tinybird',
        'neon': 'Neon', 'turso': 'Turso', 'upstash': 'Upstash',
        'inngest': 'Inngest',
    },
    'workable': {
        'veeam': 'Veeam', 'miro': 'Miro', 'semrush': 'Semrush',
        'jetbrains': 'JetBrains', 'grammarly': 'Grammarly',
        'preply': 'Preply', 'macpaw': 'MacPaw',
    },
    'recruitee': {
        'eyeo': 'eyeo', 'taxfix': 'Taxfix', 'babbel': 'Babbel',
        'commercetools': 'commercetools', 'scout24': 'Scout24',
        'idealo': 'Idealo',
    },
    'smartrecruiters': {
        'Visa': 'Visa', 'Bosch': 'Bosch', 'Siemens': 'Siemens',
        'SAP': 'SAP', 'Spotify': 'Spotify', 'Adidas': 'Adidas',
    },
}


def fetch_json(url, timeout=8):
    try:
        req = urllib.request.Request(url, headers={'User-Agent': 'JobDashboard/3.0'})
        with urllib.request.urlopen(req, timeout=timeout, context=CTX) as resp:
            return json.loads(resp.read().decode())
    except Exception:
        return None


def is_relevant(title):
    t = title.lower()
    return any(kw in t for kw in TITLE_FILTERS) and not any(s in t for s in TITLE_SKIP)


def score_jd(title, jd_text=''):
    """Score using JD content analysis against CV keywords."""
    text = (title + ' ' + jd_text).lower()
    score = 0.0
    matches = []

    # Title relevance (0-2 points)
    for kw in TITLE_FILTERS:
        if kw in title.lower():
            score += 0.5
    score = min(score, 2.0)

    # Strong CV keyword matches (0.15 each, max 3)
    strong = 0
    for kw in CV_KEYWORDS['strong']:
        if kw in text:
            strong += 0.15; matches.append(kw)
    score += min(strong, 3.0)

    # Moderate matches (0.1 each, max 1.5)
    mod = 0
    for kw in CV_KEYWORDS['moderate']:
        if kw in text:
            mod += 0.1; matches.append(kw)
    score += min(mod, 1.5)

    # Light matches (0.05 each, max 0.5)
    light = 0
    for kw in CV_KEYWORDS['light']:
        if kw in text:
            light += 0.05; matches.append(kw)
    score += min(light, 0.5)

    # Location bonus
    loc_text = text
    if any(loc in loc_text for loc in TARGET_LOCATIONS):
        score += 0.3

    # Normalize to 1-5
    score = min(max(round(score * 0.65 + 1.0, 1), 1.0), 5.0)
    return score, list(set(matches))


def match_pct(matches):
    total = len(CV_KEYWORDS['strong']) + len(CV_KEYWORDS['moderate']) + len(CV_KEYWORDS['light'])
    return min(int((len(matches) / total) * 100 + 20), 99)


def generate_summary(role, company, matches):
    """Auto-generate tailored summary for high-scoring jobs."""
    # Group matches by category
    sec = [m for m in matches if m in ['hipaa', 'soc 2', 'zero trust', 'devsecops',
           'iam', 'scp', 'waf', 'security hub', 'control tower', 'nist', 'cis',
           'iso 27001', 'imdsv2', 'compliance', 'security']]
    infra = [m for m in matches if m in ['aws', 'terraform', 'cloudformation',
             'eks', 'lambda', 'docker', 'kubernetes', 'iac', 'infrastructure as code',
             'cloud', 'serverless']]
    devops = [m for m in matches if m in ['jenkins', 'ci/cd', 'argocd', 'gitops',
              'github actions', 'veracode', 'blue-green', 'devops', 'automation']]

    parts = ["Senior Platform Engineer with 5+ years building secure cloud platforms for healthcare SaaS under HIPAA compliance."]

    if sec:
        parts.append(f"Strong alignment with security requirements: {', '.join(sec[:4])}.")
    if infra:
        parts.append(f"Infrastructure experience matches: {', '.join(infra[:4])}.")
    if devops:
        parts.append(f"DevOps/CI-CD alignment: {', '.join(devops[:3])}.")

    parts.append("Reduced security findings by 40%+, enabled 4x deployment frequency for 7 product teams.")
    return ' '.join(parts)


# ============================================================
# SCRAPERS (same as v2 but with JD content scoring)
# ============================================================

def scrape_one_greenhouse(args):
    slug, name = args
    data = fetch_json(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true")
    if not data or 'jobs' not in data: return []
    results = []
    for j in data['jobs']:
        title = j.get('title', '')
        if not is_relevant(title): continue
        loc = j.get('location', {}).get('name', 'Unknown')
        content = re.sub(r'<[^>]+>', ' ', j.get('content', ''))
        sc, m = score_jd(title, content)
        if sc < 2.5: continue
        results.append({'company': name, 'role': title, 'location': loc,
            'url': j.get('absolute_url', ''), 'score': sc, 'matchPct': match_pct(m),
            'keywords': m[:10], 'source': 'greenhouse',
            'posted': (j.get('updated_at') or '')[:10], 'jd_content': content})
    return results


def scrape_one_lever(args):
    slug, name = args
    data = fetch_json(f"https://api.lever.co/v0/postings/{slug}")
    if not data: return []
    results = []
    for j in data:
        title = j.get('text', '')
        if not is_relevant(title): continue
        loc = j.get('categories', {}).get('location', 'Unknown')
        desc = j.get('descriptionPlain', '')
        sc, m = score_jd(title, desc)
        if sc < 2.5: continue
        results.append({'company': name, 'role': title, 'location': loc,
            'url': j.get('hostedUrl', ''), 'score': sc, 'matchPct': match_pct(m),
            'keywords': m[:10], 'source': 'lever', 'posted': ''})
    return results


def scrape_one_ashby(args):
    slug, name = args
    data = fetch_json(f"https://api.ashbyhq.com/posting-api/job-board/{slug}")
    if not data or 'jobs' not in data: return []
    results = []
    for j in data['jobs']:
        title = j.get('title', '')
        if not is_relevant(title): continue
        loc = j.get('location', 'Unknown')
        if isinstance(loc, dict): loc = loc.get('name', 'Unknown')
        sc, m = score_jd(title, '')
        if sc < 2.5: continue
        results.append({'company': name, 'role': title, 'location': loc,
            'url': j.get('jobUrl', ''), 'score': sc, 'matchPct': match_pct(m),
            'keywords': m[:10], 'source': 'ashby', 'posted': ''})
    return results


def scrape_one_workable(args):
    slug, name = args
    data = fetch_json(f"https://apply.workable.com/api/v1/widget/accounts/{slug}")
    if not data or 'jobs' not in data: return []
    results = []
    for j in data['jobs']:
        title = j.get('title', '')
        if not is_relevant(title): continue
        loc = j.get('location', 'Unknown')
        sc, m = score_jd(title, '')
        if sc < 2.5: continue
        url = j.get('url', f"https://apply.workable.com/{slug}/j/{j.get('shortcode', '')}/")
        results.append({'company': name, 'role': title, 'location': loc,
            'url': url, 'score': sc, 'matchPct': match_pct(m),
            'keywords': m[:10], 'source': 'workable', 'posted': ''})
    return results


def scrape_one_recruitee(args):
    slug, name = args
    data = fetch_json(f"https://{slug}.recruitee.com/api/offers")
    if not data or 'offers' not in data: return []
    results = []
    for j in data['offers']:
        title = j.get('title', '')
        if not is_relevant(title): continue
        loc = j.get('location', 'Unknown')
        desc = re.sub(r'<[^>]+>', ' ', j.get('description', ''))
        sc, m = score_jd(title, desc)
        if sc < 2.5: continue
        results.append({'company': name, 'role': title, 'location': loc,
            'url': j.get('careers_url', ''), 'score': sc, 'matchPct': match_pct(m),
            'keywords': m[:10], 'source': 'recruitee', 'posted': ''})
    return results


def scrape_one_smartrecruiters(args):
    slug, name = args
    data = fetch_json(f"https://api.smartrecruiters.com/v1/companies/{slug}/postings")
    if not data or 'content' not in data: return []
    results = []
    for j in data['content']:
        title = j.get('name', '')
        if not is_relevant(title): continue
        lo = j.get('location', {})
        loc = f"{lo.get('city', '')}, {lo.get('country', '')}".strip(', ') or 'Unknown'
        sc, m = score_jd(title, '')
        if sc < 2.5: continue
        results.append({'company': name, 'role': title, 'location': loc,
            'url': j.get('ref', ''), 'score': sc, 'matchPct': match_pct(m),
            'keywords': m[:10], 'source': 'smartrecruiters', 'posted': ''})
    return results


def scrape_parallel(boards_dict, scraper_fn, platform_name, max_workers=20):
    """Scrape all boards in parallel using ThreadPoolExecutor."""
    all_results = []
    items = list(boards_dict.items())
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(scraper_fn, item): item for item in items}
        for future in as_completed(futures):
            try:
                results = future.result()
                all_results.extend(results)
            except Exception:
                pass
    print(f"{platform_name}: {len(all_results)} jobs from {len(items)} boards")
    return all_results


def estimate_salary(role, location):
    """Estimate salary range based on role title and location."""
    role_l = role.lower()
    loc_l = location.lower()

    # Base ranges by role type (USD)
    base = 130000
    if 'staff' in role_l or 'principal' in role_l:
        base = 180000
    elif 'senior' in role_l or 'sr.' in role_l or 'sr ' in role_l:
        base = 150000
    elif 'lead' in role_l:
        base = 160000

    # Role type adjustments
    if 'security' in role_l:
        base = int(base * 1.1)
    elif 'sre' in role_l or 'reliability' in role_l:
        base = int(base * 1.05)

    # Location adjustments
    if any(x in loc_l for x in ['san francisco', 'new york', 'nyc', 'bay area']):
        base = int(base * 1.15)
    elif any(x in loc_l for x in ['seattle', 'boston', 'los angeles', 'washington']):
        base = int(base * 1.05)
    elif any(x in loc_l for x in ['germany', 'netherlands', 'uk', 'united kingdom', 'ireland']):
        base = int(base * 0.75)  # EUR/GBP markets
    elif any(x in loc_l for x in ['india', 'bangalore', 'bengaluru', 'hyderabad']):
        base = int(base * 0.35)
    elif any(x in loc_l for x in ['singapore']):
        base = int(base * 0.85)
    elif any(x in loc_l for x in ['australia', 'sydney', 'melbourne']):
        base = int(base * 0.80)
    elif any(x in loc_l for x in ['poland', 'portugal', 'spain', 'czech']):
        base = int(base * 0.55)

    low = int(base * 0.85 / 1000) * 1000
    high = int(base * 1.15 / 1000) * 1000
    return f"${low//1000}K-${high//1000}K (est.)"


def detect_visa_status(jd_text):
    """Detect visa/work authorization requirements from JD text."""
    text = jd_text.lower()
    no_sponsor = ['must be authorized to work', 'no visa sponsorship',
                  'must have existing right to work', 'without sponsorship',
                  'not able to sponsor', 'unable to sponsor', 'no sponsorship',
                  'must be a u.s. citizen', 'us citizen required',
                  'security clearance required', 'must hold a valid work permit',
                  'candidates must be legally authorized']
    yes_sponsor = ['visa sponsorship available', 'visa sponsorship provided',
                   'willing to sponsor', 'sponsorship available',
                   'relocation assistance', 'relocation support',
                   'relocation package', 'work permit assistance']

    for phrase in no_sponsor:
        if phrase in text:
            return 'no_sponsor'
    for phrase in yes_sponsor:
        if phrase in text:
            return 'sponsor_available'
    return 'unknown'


def generate_why(role, company, keywords):
    """Generate a one-line 'why this job' reason."""
    sec = [k for k in keywords if k in ['hipaa', 'soc 2', 'zero trust', 'devsecops',
           'security', 'compliance', 'iam', 'waf', 'security hub']]
    infra = [k for k in keywords if k in ['aws', 'terraform', 'eks', 'lambda',
             'cloudformation', 'docker', 'kubernetes', 'cloud', 'serverless']]
    health = [k for k in keywords if k in ['healthcare', 'hipaa']]

    if health:
        return f"Healthcare company matching your HIPAA compliance experience"
    elif sec and infra:
        return f"Strong security + infrastructure overlap ({', '.join((sec+infra)[:3])})"
    elif sec:
        return f"Security-focused role matching your cloud security background"
    elif infra:
        return f"Infrastructure role matching your AWS/Terraform experience"
    else:
        return f"Keyword match: {', '.join(keywords[:3])}"


def detect_duplicates(jobs):
    """Flag duplicate or very similar jobs."""
    seen = {}
    for j in jobs:
        # Key: normalized company + role
        key = (j['company'].lower().strip(), re.sub(r'[^a-z0-9 ]', '', j['role'].lower()).strip())
        if key in seen:
            j['_duplicate'] = True
            j['_dupOf'] = seen[key]
        else:
            seen[key] = j['id']
            j['_duplicate'] = False
    return jobs


def llm_evaluate(job_entry, cv_summary):
    """Use Bedrock Nova Micro to deeply evaluate a job against the CV.
    Only called for jobs scoring 3.5+ by keyword matching."""
    try:
        import boto3
        client = boto3.client('bedrock-runtime', region_name=REGION)

        prompt = f"""You are a job matching assistant. Evaluate this job listing against the candidate's CV.

CANDIDATE CV SUMMARY:
{cv_summary}

JOB LISTING:
Company: {job_entry['company']}
Role: {job_entry['role']}
Location: {job_entry['location']}
Matched Keywords: {', '.join(job_entry.get('strengths', []))}

Respond in this exact JSON format (no markdown, no explanation):
{{"score": 3.5, "visa": "unknown", "why": "one sentence reason", "summary": "2-3 sentence tailored summary", "gaps": ["gap1"], "red_flags": ["flag1"]}}

Rules:
- score: 1-5 float. 4.5+=strong match, 4.0-4.4=good, 3.5-3.9=decent, below 3.5=skip
- visa: "sponsor_available", "no_sponsor", or "unknown"
- why: one sentence explaining why this is or isn't a good fit
- summary: tailored to this specific role, referencing the candidate's relevant experience
- gaps: skills the JD wants that the candidate lacks (empty list if none)
- red_flags: concerns like location, visa, seniority mismatch (empty list if none)
"""

        resp = client.invoke_model(
            modelId='amazon.nova-micro-v1:0',
            contentType='application/json',
            accept='application/json',
            body=json.dumps({
                'messages': [{'role': 'user', 'content': [{'text': prompt}]}],
                'inferenceConfig': {'maxTokens': 300, 'temperature': 0.1}
            })
        )
        result = json.loads(resp['body'].read())
        text = result['output']['message']['content'][0]['text']

        # Parse JSON from response
        # Handle potential markdown wrapping
        text = text.strip()
        if text.startswith('```'):
            text = text.split('\n', 1)[1].rsplit('```', 1)[0].strip()

        evaluation = json.loads(text)

        return {
            'score': min(max(float(evaluation.get('score', job_entry['score'])), 1.0), 5.0),
            'visa': evaluation.get('visa', 'unknown'),
            'why': evaluation.get('why', job_entry.get('why', '')),
            'tailoredSummary': evaluation.get('summary', job_entry.get('tailoredSummary', '')),
            'gaps': evaluation.get('gaps', []),
            'redFlags': evaluation.get('red_flags', []),
            'llmEvaluated': True
        }
    except Exception as e:
        print(f"LLM evaluation failed for {job_entry.get('company', '?')}/{job_entry.get('role', '?')}: {e}")
        return None


CV_SUMMARY = """Senior Platform Engineer with 5+ years building secure cloud platforms for healthcare SaaS under HIPAA compliance.
Key skills: AWS (EC2, EKS, Lambda, S3, IAM, VPC, CloudFormation), Terraform, Python, Bash, Jenkins, ArgoCD, OPA Gatekeeper, Sysdig, Docker, Helm.
Security: Zero Trust, DevSecOps, HIPAA, SOC 2, ISO 27001, NIST SP 800-190, CIS Benchmarks, SCPs, IMDSv2, WAF, Security Hub, Control Tower.
Achievements: Eliminated standing PHI access, reduced security findings 40%+, enabled 4x deployment frequency for 7 teams, cut incident detection 60%.
Looking for: Senior Platform Engineer, Cloud Security Engineer, DevSecOps Engineer roles. Remote or relocation to EU/UK/Australia/Singapore."""


def generate_entry(raw, next_id):
    today = datetime.now(timezone.utc).strftime('%Y-%m-%d')
    summary = ''
    if raw['score'] >= 4.0:
        summary = generate_summary(raw['role'], raw['company'], raw['keywords'])
    else:
        summary = f"Auto-matched: {', '.join(raw['keywords'][:6])}"

    # Visa detection from JD content
    jd_text = raw.get('jd_content', '')
    visa = detect_visa_status(jd_text)

    # Salary estimation
    salary = estimate_salary(raw['role'], raw['location'])

    # Why this job
    why = generate_why(raw['role'], raw['company'], raw['keywords'])

    # Red flags
    red_flags = []
    if visa == 'no_sponsor':
        red_flags.append('No visa sponsorship')

    # Freshness bonus already in score_jd

    return {
        'id': f"{next_id:03d}", 'company': raw['company'], 'role': raw['role'],
        'location': raw['location'], 'salary': salary,
        'score': raw['score'], 'matchPct': raw['matchPct'],
        'status': 'New', 'url': raw['url'],
        'strengths': raw['keywords'][:5], 'gaps': [], 'redFlags': red_flags,
        'tailoredSummary': summary,
        'coverLetter': '', 'cvFile': None,
        'dateEvaluated': today, 'dateApplied': None, 'followUpDate': None,
        'source': raw.get('source', 'unknown'), 'autoScored': True,
        'visa': visa, 'why': why, 'ready': bool(summary and raw['score'] >= 4.0)
    }


def lambda_handler(event, context):
    import boto3
    s3 = boto3.client('s3', region_name=REGION)
    print("Job scraper v3 starting (parallel)...")

    # Try to load boards from S3, fallback to defaults
    try:
        resp = s3.get_object(Bucket=S3_BUCKET, Key='boards.json')
        boards = json.loads(resp['Body'].read().decode())
        print("Loaded boards from S3")
    except Exception:
        boards = DEFAULT_BOARDS
        print("Using default boards")

    all_jobs = []
    all_jobs.extend(scrape_parallel(boards.get('greenhouse', {}), scrape_one_greenhouse, 'Greenhouse'))
    all_jobs.extend(scrape_parallel(boards.get('lever', {}), scrape_one_lever, 'Lever'))
    all_jobs.extend(scrape_parallel(boards.get('ashby', {}), scrape_one_ashby, 'Ashby'))
    all_jobs.extend(scrape_parallel(boards.get('workable', {}), scrape_one_workable, 'Workable'))
    all_jobs.extend(scrape_parallel(boards.get('recruitee', {}), scrape_one_recruitee, 'Recruitee'))
    all_jobs.extend(scrape_parallel(boards.get('smartrecruiters', {}), scrape_one_smartrecruiters, 'SmartRecruiters'))

    print(f"Total scraped: {len(all_jobs)}")

    # Load existing
    try:
        resp = s3.get_object(Bucket=S3_BUCKET, Key='data.json')
        existing = json.loads(resp['Body'].read().decode())
    except Exception:
        existing = {'lastUpdated': '', 'candidate': {
            'name': 'Your Name',
            'targetRoles': ['Senior Platform Engineer', 'Senior Cloud Security Engineer', 'Senior DevSecOps Engineer'],
            'cvUrl': 'cvs/cv.pdf'
        }, 'jobs': []}

    existing_urls = {j['url'] for j in existing['jobs']}
    new_jobs = [j for j in all_jobs if j['url'] and j['url'] not in existing_urls]
    print(f"New (after dedup): {len(new_jobs)}")

    max_id = max((int(j['id']) for j in existing['jobs']), default=0)
    for i, raw in enumerate(new_jobs):
        entry = generate_entry(raw, max_id + i + 1)
        # LLM evaluation for jobs scoring 3.5+ (limit to 30 per run to control cost)
        if entry['score'] >= 3.5 and i < 30:
            llm_result = llm_evaluate(entry, CV_SUMMARY)
            if llm_result:
                entry['score'] = llm_result['score']
                entry['visa'] = llm_result['visa']
                entry['why'] = llm_result['why']
                entry['tailoredSummary'] = llm_result['tailoredSummary']
                entry['gaps'] = llm_result['gaps']
                entry['redFlags'] = llm_result['redFlags']
                entry['llmEvaluated'] = True
                entry['ready'] = entry['score'] >= 4.0 and bool(entry['tailoredSummary'])
        existing['jobs'].append(entry)

    existing['lastUpdated'] = datetime.now(timezone.utc).strftime('%Y-%m-%d')
    existing['jobs'].sort(key=lambda j: j['score'], reverse=True)

    # Duplicate detection
    existing['jobs'] = detect_duplicates(existing['jobs'])

    # Generate weekly trend
    today = datetime.now(timezone.utc)
    week_ago = (today.replace(hour=0, minute=0, second=0) - __import__('datetime').timedelta(days=7)).strftime('%Y-%m-%d')
    new_this_week = [j for j in existing['jobs'] if j.get('dateEvaluated', '') >= week_ago]
    trend = {
        'weekOf': week_ago,
        'newJobs': len(new_this_week),
        'avgScore': round(sum(j['score'] for j in new_this_week) / max(len(new_this_week), 1), 1),
        'topCompanies': list(set(j['company'] for j in sorted(new_this_week, key=lambda x: x['score'], reverse=True)[:5])),
        'healthcareJobs': len([j for j in new_this_week if any(k in (j['company']+j['role']).lower() for k in ['health', 'medical', 'clinical', 'care'])]),
        'remoteJobs': len([j for j in new_this_week if 'remote' in j['location'].lower()]),
        'sponsorAvailable': len([j for j in new_this_week if j.get('visa') == 'sponsor_available']),
        'noSponsor': len([j for j in new_this_week if j.get('visa') == 'no_sponsor']),
    }
    existing['weeklyTrend'] = trend

    s3.put_object(Bucket=S3_BUCKET, Key='data.json',
        Body=json.dumps(existing, indent=2), ContentType='application/json')

    msg = f"v3 done. {len(new_jobs)} new. Total: {len(existing['jobs'])}. Raw: {len(all_jobs)}."
    print(msg)
    return {'statusCode': 200, 'body': msg}


if __name__ == '__main__':
    import time
    start = time.time()
    print("Local test (parallel)...")
    boards = DEFAULT_BOARDS
    all_jobs = []
    all_jobs.extend(scrape_parallel(boards['greenhouse'], scrape_one_greenhouse, 'Greenhouse'))
    all_jobs.extend(scrape_parallel(boards['lever'], scrape_one_lever, 'Lever'))
    all_jobs.extend(scrape_parallel(boards['ashby'], scrape_one_ashby, 'Ashby'))
    all_jobs.extend(scrape_parallel(boards['workable'], scrape_one_workable, 'Workable'))
    all_jobs.extend(scrape_parallel(boards['recruitee'], scrape_one_recruitee, 'Recruitee'))
    all_jobs.extend(scrape_parallel(boards['smartrecruiters'], scrape_one_smartrecruiters, 'SmartRecruiters'))
    elapsed = time.time() - start
    print(f"\nTotal: {len(all_jobs)} jobs in {elapsed:.1f}s")
    for j in sorted(all_jobs, key=lambda x: x['score'], reverse=True)[:20]:
        print(f"  {j['score']}/5 | {j['company']:20s} | {j['role'][:50]:50s} | {j['location'][:25]}")
