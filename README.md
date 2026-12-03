# timecapsule-mailer

AWS Lambda function `timecapsule-dev-mailer` for [TimeCapsule](https://github.com/hakonn5-cloud/timecapsule) (Lab 7: serverless and events).

Reads `capsule.sealed` events from the SQS queue `timecapsule-dev-mail`, waits `MAIL_DELAY_SECONDS` (a slow mail server) and writes one row to `notifications`. A repeated message does not create a second row: the event id is stored in `notifications.event_id` (UNIQUE) and the insert uses `ON CONFLICT DO NOTHING`. Failed messages of a batch are reported with `batchItemFailures`.

Event formats: [docs/events.md](https://github.com/hakonn5-cloud/timecapsule/blob/main/docs/events.md).

## Build

Python 3.12, PostgreSQL driver [pg8000](https://pypi.org/project/pg8000/) (pure Python, so it can be installed on any OS).

```bash
pip install -r requirements.txt -t package
cp lambda_function.py package/
cd package && zip -r ../mailer.zip . && cd ..
aws lambda update-function-code --function-name timecapsule-dev-mailer --zip-file fileb://mailer.zip
```

## Configuration

Handler `lambda_function.lambda_handler`, runs in the private subnets of `timecapsule-dev-vpc` with Security Group `timecapsule-dev-lambda-sg`.

| Variable | Meaning |
| -------- | ------- |
| `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER` | RDS PostgreSQL connection |
| `DB_PASSWORD` | database password (set in the Lambda console, never committed) |
| `MAIL_DELAY_SECONDS` | simulated mail server delay, default 3 |
