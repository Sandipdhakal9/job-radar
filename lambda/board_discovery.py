"""
Board Discovery Lambda - Finds new company boards across ATS platforms.
Runs weekly. Tries company name slugs against Greenhouse, Lever, Ashby,
Workable APIs and saves working ones to boards.json in S3.
"""
import json
import urllib.request
import ssl
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

S3_BUCKET = os.environ.get('S3_BUCKET', 'my-job-dashboard')
REGION = os.environ.get('AWS_REGION', 'us-east-1')

CTX = ssl.create_default_context()
try:
    CTX.check_hostname = False
    CTX.verify_mode = ssl.CERT_NONE
except Exception:
    pass

# Master list of tech companies to try as slugs.
# These are common slug patterns: lowercase, hyphens, no spaces.
COMPANY_SLUGS = [
    # FAANG / Big Tech
    'google', 'meta', 'amazon', 'apple', 'microsoft', 'netflix',
    # Cloud / Infra
    'databricks', 'snowflake', 'cloudflare', 'datadog', 'elastic',
    'grafanalabs', 'gitlab', 'mongodb', 'confluent', 'cockroachlabs',
    'timescale', 'planetscale', 'neon', 'aiven', 'redpandadata',
    'clickhouse', 'singlestore', 'yugabyte', 'starburst', 'materialize',
    'supabase', 'turso', 'upstash', 'tinybird',
    # DevTools / CI-CD
    'circleci', 'launchdarkly', 'postman', 'jfrog', 'harness',
    'pulumi', 'spacelift', 'env0', 'buildkite', 'earthly',
    'dagger', 'depot', 'gitpod', 'tailscale', 'teleport',
    'dopplerhq', 'netlify', 'vercel', 'render', 'fly', 'railway',
    # Security
    'snyk', 'wiz', 'orcasecurity', 'aquasecurity', 'sysdig',
    'lacework', 'sentinelone', 'crowdstrike', 'paloaltonetworks',
    'zscaler', 'okta', 'auth0', 'abnormalsecurity',
    'cybereason', 'vectra', 'bridgecrew',
    # Healthcare Tech
    'includedhealth', 'ro', 'color', 'hinge-health', 'hingehealth',
    'springhealth', 'lyrahealth', 'omadahealth', 'collectivehealth',
    'cityblock', 'zocdoc', 'doctolib', 'teladochealth', 'teladoc',
    'dispatchhealth', 'athenahealth', 'veracode', 'aledade',
    'devoted', 'devotedhealth', 'oscar', 'oscarhealth',
    'tempus', 'flatironhealth', 'flatiron', 'virta', 'virtahealth',
    'cerebral', 'headway', 'noom', 'hims', 'himsandhers',
    'peartherapeutics', 'colorhealth',
    # Fintech
    'stripe', 'plaid', 'brex', 'rippling', 'gusto', 'coinbase',
    'robinhood', 'chime', 'marqeta', 'affirm', 'sofi',
    'nerdwallet', 'toast', 'ramp', 'mercury', 'wise',
    'revolut', 'klarna', 'adyen', 'monzo', 'starling',
    'n26', 'sumup',
    # European Tech
    'contentful', 'personio', 'sennder', 'deliveryhero',
    'hellofresh', 'zalando', 'trivago', 'ecosia', 'flixbus',
    'messagebird', 'wefox', 'eyesecurity', 'form3',
    'miro', 'semrush', 'jetbrains', 'grammarly',
    'taxfix', 'babbel', 'commercetools', 'scout24', 'idealo',
    # SaaS / Productivity
    'hubspot', 'zendesk', 'intercom', 'pagerduty', 'splunk',
    'algolia', 'segment', 'mux', 'twilio', 'sendgrid',
    'notion', 'airtable', 'figma', 'canva', 'linear',
    'retool', 'resend', 'cal', 'inngest',
    # Marketplace / Consumer
    'doordash', 'lyft', 'airbnb', 'pinterest', 'reddit',
    'snap', 'discord', 'spotify', 'dropbox',
    # Data / AI
    'dbt-labs', 'dbtlabs', 'fivetran', 'airbyte', 'prefect',
    'dagster', 'temporal', 'anyscale', 'weights-and-biases',
    'wandb', 'huggingface', 'cohere', 'anthropic', 'openai',
    'mistral', 'together', 'modal', 'replicate',
    # Enterprise
    'palantir', 'hashicorp', 'vmware', 'nutanix',
    'veeam', 'rubrik', 'cohesity',
    # More companies
    'square', 'block', 'shopify', 'atlassian', 'asana',
    'monday', 'clickup', 'loom', 'calendly', 'zapier',
    'webflow', 'framer', 'sanity', 'prisma', 'planetscale',
    'upstash', 'nhost', 'appwrite', 'convex',
    # Consulting / Services
    'thoughtworks', 'slalom', 'accenture',
    # More tech companies (batch 2)
    'twitch', 'zoom', 'slack', 'salesforce', 'servicenow',
    'workday', 'splunk', 'pagerduty', 'newrelic', 'elastic',
    'grafana', 'influxdata', 'prometheus', 'thanos',
    'rancher', 'suse', 'redhat', 'canonical', 'ubuntu',
    'docker', 'containerd', 'istio', 'envoy', 'linkerd',
    'traefik', 'nginx', 'kong', 'apigee', 'mulesoft',
    # More security companies
    'fortinet', 'checkpoint', 'sophos', 'trendmicro',
    'carbonblack', 'fireeye', 'mandiant', 'rapid7',
    'qualys', 'tenable', 'beyondtrust', 'sailpoint',
    'cyberark', 'onespan', 'varonis', 'proofpoint',
    'mimecast', 'barracuda', 'imperva', 'f5',
    # More healthcare
    'epic', 'cerner', 'allscripts', 'medidata',
    'veeva', 'iqvia', 'healtheon', 'practicefusion',
    'kareo', 'drchrono', 'eclinicalworks', 'nextgen',
    'greenway', 'modernizing-medicine', 'patientpop',
    # More European
    'booking', 'adyen', 'mollie', 'bunq', 'backbase',
    'mambu', 'thought-machine', 'starling', 'monzo',
    'transferwise', 'wise', 'revolut', 'n26',
    'trade-republic', 'scalable-capital', 'wealthsimple',
    'celonis', 'uipath', 'automation-anywhere',
    'dataiku', 'datarobot', 'h2o', 'domino-data-lab',
    # More data/ML
    'databricks', 'snowflake', 'dbt-labs', 'fivetran',
    'airbyte', 'prefect', 'dagster', 'temporal',
    'ray', 'anyscale', 'modal', 'replicate',
    'huggingface', 'cohere', 'anthropic', 'openai',
    'mistral', 'together', 'groq', 'cerebras',
    'sambanova', 'graphcore', 'habana',
    # More fintech
    'plaid', 'mx', 'yodlee', 'finicity',
    'dwolla', 'modern-treasury', 'increase', 'column',
    'lithic', 'highnote', 'unit', 'bond',
    'synapse', 'treasury-prime', 'galileo',
    # More SaaS
    'amplitude', 'mixpanel', 'heap', 'fullstory',
    'hotjar', 'logrocket', 'sentry', 'bugsnag',
    'rollbar', 'honeycomb', 'lightstep', 'chronosphere',
    'observe', 'cribl', 'mezmo', 'coralogix',
    # Infra / hosting
    'digitalocean', 'linode', 'vultr', 'hetzner',
    'ovh', 'scaleway', 'upcloud', 'equinix',
    'coreweave', 'lambda-cloud', 'paperspace',
    # Developer platforms
    'github', 'gitlab', 'bitbucket', 'sourcegraph',
    'codestream', 'codeclimate', 'codecov', 'coveralls',
    'snyk', 'sonarqube', 'checkmarx', 'veracode',
    'whitesource', 'blackduck', 'synopsys',
]


def check_greenhouse(slug):
    """Check if a Greenhouse board exists and has jobs."""
    try:
        url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"
        req = urllib.request.Request(url, headers={'User-Agent': 'BoardDiscovery/1.0'})
        with urllib.request.urlopen(req, timeout=5, context=CTX) as resp:
            data = json.loads(resp.read().decode())
            if data and 'jobs' in data and len(data['jobs']) > 0:
                return ('greenhouse', slug, len(data['jobs']))
    except Exception:
        pass
    return None


def check_lever(slug):
    """Check if a Lever board exists and has jobs."""
    try:
        url = f"https://api.lever.co/v0/postings/{slug}"
        req = urllib.request.Request(url, headers={'User-Agent': 'BoardDiscovery/1.0'})
        with urllib.request.urlopen(req, timeout=5, context=CTX) as resp:
            data = json.loads(resp.read().decode())
            if data and len(data) > 0:
                return ('lever', slug, len(data))
    except Exception:
        pass
    return None


def check_ashby(slug):
    """Check if an Ashby board exists and has jobs."""
    try:
        url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}"
        req = urllib.request.Request(url, headers={'User-Agent': 'BoardDiscovery/1.0'})
        with urllib.request.urlopen(req, timeout=5, context=CTX) as resp:
            data = json.loads(resp.read().decode())
            if data and 'jobs' in data and len(data['jobs']) > 0:
                return ('ashby', slug, len(data['jobs']))
    except Exception:
        pass
    return None


def check_workable(slug):
    """Check if a Workable board exists and has jobs."""
    try:
        url = f"https://apply.workable.com/api/v1/widget/accounts/{slug}"
        req = urllib.request.Request(url, headers={'User-Agent': 'BoardDiscovery/1.0'})
        with urllib.request.urlopen(req, timeout=5, context=CTX) as resp:
            data = json.loads(resp.read().decode())
            if data and 'jobs' in data and len(data['jobs']) > 0:
                return ('workable', slug, len(data['jobs']))
    except Exception:
        pass
    return None


def discover_boards(slug):
    """Try a slug against all ATS platforms."""
    results = []
    for checker in [check_greenhouse, check_lever, check_ashby, check_workable]:
        result = checker(slug)
        if result:
            results.append(result)
    return results


def lambda_handler(event, context):
    import boto3
    s3 = boto3.client('s3', region_name=REGION)
    print(f"Board discovery starting. Testing {len(COMPANY_SLUGS)} slugs...")

    # Load existing boards
    try:
        resp = s3.get_object(Bucket=S3_BUCKET, Key='boards.json')
        boards = json.loads(resp['Body'].read().decode())
    except Exception:
        boards = {'greenhouse': {}, 'lever': {}, 'ashby': {}, 'workable': {},
                  'recruitee': {}, 'smartrecruiters': {}}

    # Discover in parallel
    found = []
    with ThreadPoolExecutor(max_workers=30) as executor:
        futures = {executor.submit(discover_boards, slug): slug for slug in COMPANY_SLUGS}
        for future in as_completed(futures):
            slug = futures[future]
            try:
                results = future.result()
                for platform, s, count in results:
                    # Use slug as both key and display name (title case)
                    name = slug.replace('-', ' ').replace('_', ' ').title()
                    if s not in boards.get(platform, {}):
                        boards.setdefault(platform, {})[s] = name
                        found.append((platform, s, name, count))
            except Exception:
                pass

    # Save updated boards
    s3.put_object(Bucket=S3_BUCKET, Key='boards.json',
        Body=json.dumps(boards, indent=2), ContentType='application/json')

    total = sum(len(v) for v in boards.values())
    msg = f"Discovery done. {len(found)} new boards found. Total: {total} boards across {len(boards)} platforms."
    print(msg)
    for platform, slug, name, count in found[:20]:
        print(f"  NEW: {platform}/{slug} ({name}) - {count} jobs")

    return {'statusCode': 200, 'body': msg}


if __name__ == '__main__':
    import time
    start = time.time()
    print(f"Local test. Testing {len(COMPANY_SLUGS)} slugs...")

    found = []
    with ThreadPoolExecutor(max_workers=30) as executor:
        futures = {executor.submit(discover_boards, slug): slug for slug in COMPANY_SLUGS}
        for future in as_completed(futures):
            slug = futures[future]
            try:
                results = future.result()
                for platform, s, count in results:
                    name = slug.replace('-', ' ').title()
                    found.append((platform, s, name, count))
            except Exception:
                pass

    elapsed = time.time() - start
    print(f"\nFound {len(found)} boards in {elapsed:.1f}s")

    by_platform = {}
    for p, s, n, c in found:
        by_platform.setdefault(p, []).append((s, n, c))

    for platform, items in sorted(by_platform.items()):
        print(f"\n{platform} ({len(items)} boards):")
        for slug, name, count in sorted(items, key=lambda x: -x[2])[:10]:
            print(f"  {slug:30s} {name:25s} {count:4d} jobs")
