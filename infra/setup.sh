#!/bin/bash
# Job Radar - AWS Infrastructure Setup
# Run this once to set up all AWS resources

set -e

BUCKET_NAME="${1:-my-job-dashboard}"
REGION="${2:-us-east-1}"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

echo "Setting up Job Radar for account $ACCOUNT_ID in $REGION..."

# 1. Create S3 bucket with static website hosting
echo "Creating S3 bucket: $BUCKET_NAME"
aws s3api create-bucket --bucket "$BUCKET_NAME" --region "$REGION"
aws s3api put-public-access-block --bucket "$BUCKET_NAME" \
  --public-access-block-configuration BlockPublicAcls=false,IgnorePublicAcls=false,BlockPublicPolicy=false,RestrictPublicBuckets=false
aws s3 website "s3://$BUCKET_NAME/" --index-document index.html --error-document error.html
aws s3api put-bucket-policy --bucket "$BUCKET_NAME" --policy "{
  \"Version\": \"2012-10-17\",
  \"Statement\": [{
    \"Sid\": \"PublicRead\",
    \"Effect\": \"Allow\",
    \"Principal\": \"*\",
    \"Action\": \"s3:GetObject\",
    \"Resource\": \"arn:aws:s3:::$BUCKET_NAME/*\"
  }]
}"

# 2. Create IAM role for Lambda
echo "Creating IAM role..."
aws iam create-role --role-name job-radar-role \
  --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
aws iam attach-role-policy --role-name job-radar-role \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam put-role-policy --role-name job-radar-role --policy-name s3-access \
  --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:PutObject\",\"s3:GetObject\"],\"Resource\":\"arn:aws:s3:::$BUCKET_NAME/*\"}]}"
aws iam put-role-policy --role-name job-radar-role --policy-name bedrock-invoke \
  --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["bedrock-runtime:InvokeModel"],"Resource":"arn:aws:bedrock:*::foundation-model/amazon.nova-micro-v1:0"}]}'

echo "Waiting for IAM propagation..."
sleep 10

# 3. Package and create Lambda functions
echo "Creating Lambda functions..."
cd ../lambda
zip -j /tmp/job_scraper.zip job_scraper.py
zip -j /tmp/board_discovery.zip board_discovery.py

aws lambda create-function --function-name job-radar-scraper \
  --runtime python3.12 --handler job_scraper.lambda_handler \
  --role "arn:aws:iam::${ACCOUNT_ID}:role/job-radar-role" \
  --zip-file fileb:///tmp/job_scraper.zip \
  --timeout 180 --memory-size 512 \
  --environment "Variables={S3_BUCKET=$BUCKET_NAME}" \
  --region "$REGION"

aws lambda create-function --function-name job-radar-discovery \
  --runtime python3.12 --handler board_discovery.lambda_handler \
  --role "arn:aws:iam::${ACCOUNT_ID}:role/job-radar-role" \
  --zip-file fileb:///tmp/board_discovery.zip \
  --timeout 120 --memory-size 512 \
  --environment "Variables={S3_BUCKET=$BUCKET_NAME}" \
  --region "$REGION"

# 4. Create EventBridge schedules
echo "Setting up schedules..."
aws events put-rule --name job-radar-daily \
  --schedule-expression "cron(15 2 * * ? *)" --state ENABLED \
  --description "Daily job scrape"
aws lambda add-permission --function-name job-radar-scraper \
  --statement-id eventbridge --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn "arn:aws:events:${REGION}:${ACCOUNT_ID}:rule/job-radar-daily"
aws events put-targets --rule job-radar-daily \
  --targets "Id=scraper,Arn=arn:aws:lambda:${REGION}:${ACCOUNT_ID}:function:job-radar-scraper"

aws events put-rule --name job-radar-weekly \
  --schedule-expression "cron(0 3 ? * SUN *)" --state ENABLED \
  --description "Weekly board discovery"
aws lambda add-permission --function-name job-radar-discovery \
  --statement-id eventbridge --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn "arn:aws:events:${REGION}:${ACCOUNT_ID}:rule/job-radar-weekly"
aws events put-targets --rule job-radar-weekly \
  --targets "Id=discovery,Arn=arn:aws:lambda:${REGION}:${ACCOUNT_ID}:function:job-radar-discovery"

# 5. Deploy dashboard
echo "Deploying dashboard..."
cd ../dashboard
aws s3 sync . "s3://$BUCKET_NAME/"

# 6. Run initial discovery and scrape
echo "Running initial board discovery..."
aws lambda invoke --function-name job-radar-discovery /tmp/discovery-out.json
echo "Running initial scrape..."
aws lambda invoke --function-name job-radar-scraper /tmp/scraper-out.json

echo ""
echo "Setup complete!"
echo "Dashboard: http://$BUCKET_NAME.s3-website-$REGION.amazonaws.com"
echo "Default password: changeme (change in dashboard/index.html)"
echo ""
echo "Monthly cost estimate: ~\$1-2/month"
echo "  S3: \$0.01 | Lambda: \$0.00 (free tier) | Bedrock: \$0.30-0.50 | Route53: \$0.50 (if using custom domain)"
