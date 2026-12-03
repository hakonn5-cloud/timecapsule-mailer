"""timecapsule-dev-mailer: turns capsule.sealed events from SQS into notification rows.

The web server used to wait MAIL_DELAY_SECONDS (a slow mail server) and then insert
a row into `notifications` inside the "Seal capsule" request. Now the server only
publishes the event, and this function does the slow part in the background.

SQS delivers a message at least once, so the same event may arrive twice. The row is
written with the event id in `notifications.event_id`, which has a UNIQUE index:
a repeated event hits ON CONFLICT DO NOTHING and creates nothing.
"""
import json
import os
import ssl
import time

import pg8000.native

_conn = None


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

    if conn.run("SELECT 1 FROM notifications WHERE event_id = :e", e=event_id):
        print(f"{event_id}: duplicate, notification already exists")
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

    # Pretend we talk to a slow mail server, as mail_send() did in the web request.
    time.sleep(float(os.environ.get("MAIL_DELAY_SECONDS", "3")))

    text = f'Capsule "{title}" was sealed for you until {format_utc(open_at)}.'
    inserted = conn.run(
        """INSERT INTO notifications (capsule_id, user_id, recipient, message, event_id)
           VALUES (:c, :u, :r, :m, :e)
           ON CONFLICT (event_id) DO NOTHING
           RETURNING id""",
        c=capsule_id, u=user_id, r=recipient, m=text, e=event_id,
    )
    if inserted:
        print(f"{event_id}: notification {inserted[0][0]} for capsule {capsule_id}")
    else:
        print(f"{event_id}: duplicate, notification already exists")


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
