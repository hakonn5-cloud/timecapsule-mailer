# timecapsule-mailer

AWS Lambda function `timecapsule-dev-mailer` for [TimeCapsule](https://github.com/hakonn5-cloud/timecapsule) (Lab 7: serverless and events).

Reads `capsule.sealed` events from the SQS queue `timecapsule-dev-mail`, writes one row to `notifications` and sends a real e-mail through Amazon SES (individual work). The SES message id is saved in `notifications.email_message_id`. A repeated message does not create a second row (`notifications.event_id` is UNIQUE, the insert uses `ON CONFLICT DO NOTHING`) and a row that already has `email_message_id` is not sent again. If SES fails, the message is reported in `batchItemFailures`, SQS delivers it again and the retry sends the e-mail for the existing row; after 3 attempts it goes to `timecapsule-dev-mail-dlq`.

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
| `MAIL_FROM` | verified SES identity used as the sender |
| `SES_CONFIGURATION_SET` | optional SES configuration set |

IAM: the role `timecapsule-dev-mailer-role-artiom` has the policy `timecapsule-dev-app-ses-artiom` (`ses:SendEmail` on the sender identity only). The function has no internet access: it reaches SES through the interface VPC endpoint `com.amazonaws.eu-central-1.email` with private DNS. `boto3` comes with the Lambda Python runtime and is not packaged.
