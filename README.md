# job-radar

I got tired of checking 10 different job boards every morning, so I built this. It's a serverless system on AWS that scrapes career boards overnight and shows me what's new in a simple dashboard.

## How it works

Two Lambda functions run on a schedule:

**Board discovery** runs every Sunday. It tries ~350 company slugs against Greenhouse, Lever, Ashby, and Workable APIs to find which ones have active job boards. Saves the working ones to `boards.json` in S3.

**Job scraper** runs every morning. Reads `boards.json`, hits all the boards in parallel (ThreadPoolExecutor, finishes in under a minute), filters for roles I care about, and scores them against my CV keywords. Jobs that score well enough get sent to Bedrock Nova Micro for a deeper look. Everything lands in `data.json` on S3.

The dashboard is a single HTML file served from S3. No framework, no build step. It reads `data.json` and renders job cards with scores, filters, and pipeline tracking. Password-protected with a simple JS gate.

```
EventBridge (cron) --> Lambda (scraper) --> S3 (data.json) --> Dashboard (HTML)
                                |
                                v
                        Bedrock Nova Micro
                        (for 3.5+ scored jobs)
```

## What it actually does

Scrapes 150+ company boards daily. Scores jobs by matching JD content against your skills. Detects visa sponsorship requirements from the JD text. Estimates salary from role title + location. Flags stale postings (30+ days old). Tracks your application pipeline in the browser (localStorage). Exports to CSV if you want a spreadsheet.

The Bedrock integration is optional. Without it, you still get keyword-based scoring. With it, jobs scoring 3.5+ get a more nuanced evaluation. Costs about $0.30/month.

## Running it yourself

You need an AWS account and the CLI configured.

```bash
git clone https://github.com/Sandipdhakal9/job-radar.git
cd job-radar

# 1. Edit the keywords in lambda/job_scraper.py to match YOUR skills
# Look for CV_KEYWORDS and TITLE_FILTERS

# 2. Run the setup script
chmod +x infra/setup.sh
./infra/setup.sh your-bucket-name us-east-1
```

The setup script creates the S3 bucket, Lambda functions, IAM role, EventBridge schedules, and runs the first scrape. Takes about 2 minutes.

Change the dashboard password in `dashboard/index.html` (search for `PASS`).

## Customizing

The main things you'd change:

- `CV_KEYWORDS` in `lambda/job_scraper.py` - your skills
- `TITLE_FILTERS` - what job titles to look for
- `CV_SUMMARY` - your background (used for Bedrock evaluation)
- `TARGET_LOCATIONS` - where you want to work
- `DEFAULT_BOARDS` - companies to scrape (or let the discovery Lambda find them)

## Cost

Under $2/month. S3 and Lambda are basically free at this scale. Bedrock is the only real cost at ~$0.30-0.50/month for ~50 evaluations/day. Route 53 adds $0.50 if you use a custom domain.

## ATS APIs used

All of these have public, unauthenticated JSON APIs:

- Greenhouse: `boards-api.greenhouse.io/v1/boards/{slug}/jobs`
- Lever: `api.lever.co/v0/postings/{slug}`
- Ashby: `api.ashbyhq.com/posting-api/job-board/{slug}`
- Workable: `apply.workable.com/api/v1/widget/accounts/{slug}`

## Structure

```
lambda/
  job_scraper.py       - daily scraper + bedrock evaluation
  board_discovery.py   - weekly board finder
dashboard/
  index.html           - the whole dashboard in one file
infra/
  setup.sh             - creates all AWS resources
config.example.yml     - example config
```

## License

MIT
