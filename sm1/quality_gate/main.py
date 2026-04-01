import os
import json
import base64
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

import functions_framework
from google.cloud import storage, pubsub_v1

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-alias-normalize"
GCS_REJECTED_BUCKET = os.environ.get("GCS_REJECTED_BUCKET", f"{PROJECT_ID}-jd-rejected")

MIN_TITLE_LEN = 3
MIN_TEXT_LEN = 30

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: GCS_REJECTED_BUCKET={GCS_REJECTED_BUCKET}")

try:
    gcs = storage.Client(project=PROJECT_ID)
    print("STARTUP: GCS client OK")
except Exception as e:
    print(f"STARTUP ERROR: GCS init failed: {e}")
    gcs = None

try:
    publisher = pubsub_v1.PublisherClient()
    print("STARTUP: PubSub client OK")
except Exception as e:
    print(f"STARTUP ERROR: PubSub init failed: {e}")
    publisher = None


def _store_rejected(file_name, reason, payload):
    """Store rejected JD to GCS rejected bucket"""
    if not gcs:
        return
    try:
        bucket = gcs.bucket(GCS_REJECTED_BUCKET)
        blob = bucket.blob(f"quality_gate/{file_name}.json")
        blob.upload_from_string(
            json.dumps({
                "file": file_name,
                "reason": reason,
                "job_title": payload.get("job_title", ""),
                "jd_text_preview": payload.get("jd_text_cleaned", payload.get("jd_text", ""))[:200],
                "rejected_at": datetime.now(timezone.utc).isoformat()
            }, indent=2),
            content_type="application/json"
        )
        print(f"HANDLER: stored rejected JD to GCS: quality_gate/{file_name}.json")
    except Exception as e:
        print(f"WARNING: GCS rejected store failed: {e}")


@functions_framework.cloud_event
def quality_gate(cloud_event):
    """POSITION 2: Quality Gate - Validate JD quality before processing"""
    print("HANDLER: invoked")

    try:
        pubsub_message = cloud_event.data["message"]

        if isinstance(pubsub_message["data"], bytes):
            raw = pubsub_message["data"].decode("utf-8")
        else:
            raw = base64.b64decode(pubsub_message["data"]).decode("utf-8")

        payload = json.loads(raw)
        print(f"HANDLER: payload decoded")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    file_name = payload.get("file", "unknown")
    job_title = payload.get("job_title", "").strip()
    jd_text = payload.get("jd_text_cleaned", payload.get("jd_text", "")).strip()

    # Rule 1: Title length
    if len(job_title) < MIN_TITLE_LEN:
        print(json.dumps({"status": "fail", "reason": "job_title_too_short", "file": file_name}))
        _store_rejected(file_name, "job_title_too_short", payload)
        return

    # Rule 2: Text length
    if len(jd_text) < MIN_TEXT_LEN:
        print(json.dumps({"status": "fail", "reason": "jd_text_too_short", "file": file_name}))
        _store_rejected(file_name, "jd_text_too_short", payload)
        return

    # Rule 3: Alphabetic content
    if not any(c.isalpha() for c in jd_text):
        print(json.dumps({"status": "fail", "reason": "no_alphabetic_content", "file": file_name}))
        _store_rejected(file_name, "no_alphabetic_content", payload)
        return

    # Pass - publish to next stage
    try:
        publisher.publish(NEXT_TOPIC, json.dumps(payload).encode("utf-8"))
        print(json.dumps({"status": "pass", "file": file_name}))
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
