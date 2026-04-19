# Job Radar

Serverless job search automation on AWS. Scrapes 150+ company career boards daily, scores jobs against your CV using keyword matching and LLM analysis (Amazon Bedrock), and serves a private dashboard from S3.

Built to solve a real problem: manually checking job boards is slow and you miss good listings. This system finds them for you.

## Architecture

```
                    Weekly (Sunday)                    Daily (8 AM)
                         |                                  |
                         v                                  v
                 +----------------+                +----------------+
                 | Board Discovery|                | Job Scraper    |
                 | Lambda         |                | Lambda         |
                 +-------+--------+                +-------+--------+
                         |                                  |
                         v                                  v
                 +----------------+                +----------------+
                 | boards.json    |                | data.json      |
                 | (S3)           |----reads------>| (S3)           |
                 +----------------+                +-------+--------+
                                                           |
                                                           v
                                                   +----------------+
                                                   | Bedrock Nova   |
                                                   | Micro (LLM)   |
                                                   | $0.30/month    |
                                                   +----------------+
                                                           |
                                                           v
                                                   +----------------+
                                                   | Dashboard      |
                                                   | (S3 Website)   |
                                                   +----------------+
```

## What It Does

1. **Board Discovery** (weekly): Tests 350+ company slugs against Greenhouse, Lever, Ashby, and Workable APIs. Saves working boards to S3.

2. **Job Scraper** (daily): Scrapes all discovered boards in parallel using ThreadPoolExecutor. Filters for relevant roles (DevOps, Platform, Security, SRE, Cloud, Infrastructure). Scores each job against your CV keywords.

3. **LLM Evaluation**: Jobs scoring 3.5+ by keywords get sent to Amazon Bedrock Nova Micro for deeper analysis. The LLM reads the JD, compares to your CV, and returns: refined score, visa assessment, "why this job" reasoning, tailored summary, gaps, and red flags.

4. **Dashboard**: Static HTML served from S3. Password-protected. Shows jobs sorted by score with filters, pipeline tracking, follow-up reminders, analytics, CSV export, and more.

## Features

- 150+ company boards scraped daily via public ATS APIs
- Parallel scraping (150 boards in under 60 seconds)
- JD content analysis with CV keyword matching
- LLM-powered deep evaluation via Amazon Bedrock
- Visa sponsorship detection from JD text
- Salary estimation based on role + location
- "Why this job" one-liner for quick scanning
- Application readiness indicator
- Duplicate job detection
- Weekly trend reports
- Pipeline tracking (New > Evaluated > Applied > Interview > Offer)
- Follow-up reminders with countdown
- Stale job detection (30+ days)
- CSV export
- Score/source/location analytics
- Password-protected dashboard

## Cost

Under $2/month total:

| Service | Monthly |
|---------|---------|
| S3 | $0.01 |
| Lambda (free tier) | $0.00 |
| Bedrock Nova Micro | $0.30-0.50 |
| CloudWatch Logs | $0.00 |
| EventBridge | $0.00 |
| Route 53 (optional) | $0.50 |

## Setup

### Prerequisites
- AWS CLI configured with credentials
- Python 3.12+
- An AWS account

### Quick Start

```bash
git clone https://github.com/YOUR_USERNAME/job-radar.git
cd job-radar

# Edit config
cp config.example.yml config.yml
# Update config.yml with your skills, target roles, and preferences

# Edit CV keywords in lambda/job_scraper.py
# Update CV_KEYWORDS and CV_SUMMARY with your own

# Run setup
chmod +x infra/setup.sh
./infra/setup.sh my-job-dashboard us-east-1
```

The setup script creates all AWS resources (S3 bucket, Lambda functions, EventBridge schedules, IAM roles) and runs the initial scrape.

### Customization

1. **Target roles**: Edit `TITLE_FILTERS` in `lambda/job_scraper.py`
2. **CV keywords**: Edit `CV_KEYWORDS` dict in `lambda/job_scraper.py`
3. **Company boards**: Edit `DEFAULT_BOARDS` or let the discovery Lambda find them
4. **Dashboard password**: Edit `PASS` in `dashboard/index.html`
5. **Scrape schedule**: Edit the cron expressions in `infra/setup.sh`

## Tech Stack

- **Compute**: AWS Lambda (Python 3.12)
- **Storage**: Amazon S3 (static website hosting)
- **AI**: Amazon Bedrock (Nova Micro)
- **Scheduling**: Amazon EventBridge
- **APIs**: Greenhouse, Lever, Ashby, Workable (public job board APIs)
- **Frontend**: Vanilla HTML/CSS/JS (no framework, no build step)

## ATS Platforms Supported

| Platform | API Endpoint | Auth Required |
|----------|-------------|---------------|
| Greenhouse | `boards-api.greenhouse.io/v1/boards/{slug}/jobs` | No |
| Lever | `api.lever.co/v0/postings/{slug}` | No |
| Ashby | `api.ashbyhq.com/posting-api/job-board/{slug}` | No |
| Workable | `apply.workable.com/api/v1/widget/accounts/{slug}` | No |

## Project Structure

```
job-radar/
  lambda/
    job_scraper.py       # Daily scraper + Bedrock evaluation
    board_discovery.py   # Weekly board discovery
  dashboard/
    index.html           # Full dashboard (single file, no deps)
  infra/
    setup.sh             # One-command AWS setup
  config.example.yml     # Example configuration
  README.md
```

## License

MIT
