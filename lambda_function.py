"""timecapsule-dev-mailer: turns capsule.sealed events from SQS into real e-mails.

For each event the function writes one row to `notifications` (shown in the app) and
sends the e-mail through Amazon SES. The SES message id is stored in
`notifications.email_message_id`.

SQS delivers a message at least once, so the same event may arrive twice. The row is
written with the event id in `notifications.event_id` (UNIQUE), so a repeated event
creates no second row. A row that already has `email_message_id` is not sent again.
If SES fails, the row stays without `email_message_id`, the function reports the
message as failed and SQS delivers it again (after 3 attempts it goes to the DLQ).
"""
import json
import os
import ssl

import boto3
import pg8000.native

_conn = None
_ses = None


def ses():
    """SES v2 client. The endpoint comes from the region of the function; inside the VPC
    it resolves to the interface endpoint com.amazonaws.eu-central-1.email."""
    global _ses
    if _ses is None:
        _ses = boto3.client("sesv2")
    return _ses


def db():
    """One connection per execution environment, reused between invocations."""
    global _conn
    if _conn is None:
        # RDS accepts only encrypted connections. The RDS CA is not in the Lambda
        # trust store, so the connection is encrypted without verifying the certificate.
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        _conn = pg8000.native.Connection(
            host=os.environ["DB_HOST"],
            port=int(os.environ.get("DB_PORT", "5432")),
            database=os.environ["DB_NAME"],
            user=os.environ["DB_USER"],
            password=os.environ["DB_PASSWORD"],
            ssl_context=ctx,
            timeout=10,
        )
    return _conn


def reset_db():
    global _conn
    try:
        if _conn is not None:
            _conn.close()
    except Exception:
        pass
    _conn = None


def format_utc(value):
    # Same text as format_utc() in the PHP app: "1 Jan 2027, 10:00 UTC"
    return f"{value.day} {value:%b %Y, %H:%M} UTC"


def handle(event):
    if event.get("type") != "capsule.sealed":
        print(f"skip: unknown event type {event.get('type')!r}")
        return

    event_id = event["event_id"]
    conn = db()

    existing = conn.run(
        "SELECT id, email_message_id FROM notifications WHERE event_id = :e", e=event_id
    )
    if existing and existing[0][1]:
        print(f"{event_id}: duplicate, e-mail already sent ({existing[0][1]})")
        return

    rows = conn.run(
        """SELECT c.id, c.user_id, c.title, c.open_at,
                  COALESCE(c.recipient_email, u.email)
             FROM capsules c JOIN users u ON u.id = c.user_id
            WHERE c.id = :id""",
        id=int(event["capsule_id"]),
    )
    if not rows:
        print(f"{event_id}: capsule {event['capsule_id']} no longer exists, nothing to send")
        return
    capsule_id, user_id, title, open_at, recipient = rows[0]

    text = f'Capsule "{title}" was sealed for you until {format_utc(open_at)}.'

    if existing:
        notification_id = existing[0][0]  # row written, e-mail failed last time: retry it
    else:
        inserted = conn.run(
            """INSERT INTO notifications (capsule_id, user_id, recipient, message, event_id)
               VALUES (:c, :u, :r, :m, :e)
               ON CONFLICT (event_id) DO NOTHING
               RETURNING id""",
            c=capsule_id, u=user_id, r=recipient, m=text, e=event_id,
        )
        if not inserted:
            print(f"{event_id}: duplicate, notification already exists")
            return
        notification_id = inserted[0][0]

    message_id = send_email(recipient, f"TimeCapsule: {title}", text)
    conn.run(
        """UPDATE notifications
              SET email_message_id = :m, email_sent_at = NOW() AT TIME ZONE 'UTC'
            WHERE id = :id""",
        m=message_id, id=notification_id,
    )
    print(f"{event_id}: notification {notification_id}, SES message {message_id}")


def send_email(recipient, subject, text):
    """Send one plain-text e-mail through SES. Raises on any SES error."""
    request = {
        "FromEmailAddress": os.environ["MAIL_FROM"],
        "Destination": {"ToAddresses": [recipient]},
        "Content": {
            "Simple": {
                "Subject": {"Data": subject, "Charset": "UTF-8"},
                "Body": {"Text": {"Data": text + "\n\nTimeCapsule", "Charset": "UTF-8"}},
            }
        },
    }
    if os.environ.get("SES_CONFIGURATION_SET"):
        request["ConfigurationSetName"] = os.environ["SES_CONFIGURATION_SET"]
    return ses().send_email(**request)["MessageId"]


def lambda_handler(event, context):
    # ReportBatchItemFailures: only the failed messages go back to the queue,
    # the successful ones of the same batch are deleted.
    failures = []
    for record in event["Records"]:
        try:
            handle(json.loads(record["body"]))
        except Exception as exc:
            print(f"ERROR message {record['messageId']}: {exc!r}")
            reset_db()
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}
