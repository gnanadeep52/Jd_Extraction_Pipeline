import os, json, base64
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore, tasks_v2, pubsub_v1
import requests

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")
CALLBACK_BASE_URL = os.environ.get("CALLBACK_BASE_URL", "")
REVIEW_FORM_URL   = os.environ.get("REVIEW_FORM_URL", "")

QUEUE_NAME = f"projects/{PROJECT_ID}/locations/{REGION}/queues/jd-review-timeout-queue"

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")

try:
    db = firestore.Client(project=PROJECT_ID, database="(default)")
    print("STARTUP: Firestore client OK")
except Exception as e:
    print(f"STARTUP ERROR: Firestore init failed: {e}")
    db = None

try:
    tasks_client = tasks_v2.CloudTasksClient()
    print("STARTUP: Cloud Tasks client OK")
except Exception as e:
    print(f"STARTUP ERROR: Cloud Tasks init failed: {e}")
    tasks_client = None

try:
    publisher = pubsub_v1.PublisherClient()
    print("STARTUP: PubSub client OK")
except Exception as e:
    print(f"STARTUP ERROR: PubSub init failed: {e}")
    publisher = None


@functions_framework.cloud_event
def hitl_subscriber(cloud_event):
    """
    SM2: HITL Reviewer - Receives LOW confidence JDs
    - Write Firestore review record (status=pending)
    - Send Slack notification with approve/reject/edit buttons
    - Create 24h timeout task
    """
    print("HANDLER: invoked")

    try:
        raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
        payload = json.loads(raw)
        print(f"HANDLER: payload decoded, keys={list(payload.keys())}")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    file_name = payload.get("file", "unknown")
    doc_id = payload.get("doc_id", file_name)
    skills = payload.get("skills", [])
    confidence = payload.get("confidence", 0)
    job_title = payload.get("job_title", "Unknown")

    jd_text = payload.get("jd_text_cleaned", 
              payload.get("jd_text_normalized", 
                payload.get("jd_text", "")))

    # ── Write Firestore review record ─────────────────────
    try:
        db.collection("jd_reviews").document(doc_id).set({
            "file": file_name,
            "doc_id": doc_id,
            "job_title": job_title,
            "skills": skills,
            "confidence": confidence,
            "jd_text": jd_text,
            "status": "pending",
            "created_at": datetime.now(timezone.utc).isoformat()
        })
        print(f"HANDLER: Firestore review record written, status=pending")
    except Exception as e:
        print(f"ERROR: Firestore write failed: {e}")
        return

    # ── Send Slack notification ───────────────────────────
    try:
        _send_slack(file_name, job_title, skills, confidence, doc_id, jd_text)
        print(f"HANDLER: Slack notification sent")
    except Exception as e:
        print(f"ERROR: Slack notification failed: {e}")

    # ── Create 24h timeout task ───────────────────────────
    try:
        _create_timeout_task(doc_id, file_name)
        print(f"HANDLER: Cloud Tasks 24h timeout created")
    except Exception as e:
        print(f"ERROR: Cloud Tasks failed: {e}")

    print(json.dumps({
        "status": "pending_review",
        "file": file_name,
        "doc_id": doc_id,
        "job_title": job_title,
        "skills_count": len(skills)
    }))


def _send_slack(file_name, job_title, skills, confidence, doc_id, jd_text=""):
    approve_url = f"{CALLBACK_BASE_URL}?doc_id={doc_id}&action=approve"
    reject_url  = f"{CALLBACK_BASE_URL}?doc_id={doc_id}&action=reject"
    edit_url    = f"{REVIEW_FORM_URL}?doc_id={doc_id}"

    skills_text = "\n".join(f"• {s}" for s in skills)
    jd_preview = jd_text[:2500] + "..." if len(jd_text) > 2500 else jd_text

    message = {
        "text": f"🔍 New JD Review Required — {file_name}",
        "blocks": [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": "🔍 New JD Review Required"}
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*File:*\n{file_name}"},
                    {"type": "mrkdwn", "text": f"*Job Title:*\n{job_title}"},
                    {"type": "mrkdwn", "text": f"*Confidence:*\n{confidence:.2f}"},
                ]
            },
            {"type": "divider"},
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*📄 Job Description:*\n```\n{jd_preview}\n```"
                }
            },
            {"type": "divider"},
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*🛠 Extracted Skills ({len(skills)}):*\n{skills_text}"
                }
            },
            {"type": "divider"},
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "✅ Approve"},
                        "style": "primary",
                        "url": approve_url
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "✏️ Edit Skills"},
                        "url": edit_url
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "❌ Reject"},
                        "style": "danger",
                        "url": reject_url
                    }
                ]
            },
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": f"⏰ Expires in 24h | doc_id: `{doc_id}`"
                    }
                ]
            }
        ]
    }

    response = requests.post(SLACK_WEBHOOK_URL, json=message, timeout=10)
    response.raise_for_status()


def _create_timeout_task(doc_id, file_name):
    schedule_time = datetime.now(timezone.utc) + timedelta(hours=24)

    task = {
        "http_request": {
            "http_method": tasks_v2.HttpMethod.POST,
            "url": f"{CALLBACK_BASE_URL}/sm2/review_timeout",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "doc_id": doc_id,
                "file_name": file_name
            }).encode("utf-8")
        },
        "schedule_time": {
            "seconds": int(schedule_time.timestamp()),
            "nanos": 0
        }
    }

    tasks_client.create_task(
        request={
            "parent": QUEUE_NAME,
            "task": task
        }
    )
