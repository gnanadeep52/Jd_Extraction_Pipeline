import os, json, base64
from datetime import datetime, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore, pubsub_v1

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm3-drift"
MIN_LABELED_COUNT = int(os.environ.get("SM3_MIN_LABELED_COUNT", "500"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: MIN_LABELED_COUNT={MIN_LABELED_COUNT}")

try:
    db = firestore.Client(project=PROJECT_ID, database="(default)")
    print("STARTUP: Firestore client OK")
except Exception as e:
    print(f"STARTUP ERROR: Firestore init failed: {e}")
    db = None

try:
    publisher = pubsub_v1.PublisherClient()
    print("STARTUP: PubSub client OK")
except Exception as e:
    print(f"STARTUP ERROR: PubSub init failed: {e}")
    publisher = None


@functions_framework.cloud_event
def trigger_validator(cloud_event):
    """
    SM3 POSITION 1: Trigger Validator
    - Triggered by Cloud Scheduler (daily) via Pub/Sub
    - Checks if labeled count >= MIN_LABELED_COUNT in jd_counters
    - If yes, publishes to jd-sm3-drift to start drift detection
    - If no, logs and exits (retrain not yet warranted)
    """
    print("HANDLER: invoked")

    # ── Read labeled count from Firestore ─────────────────
    try:
        doc = db.collection("jd_counters").document("sm3_stats").get()
        if doc.exists:
            data = doc.to_dict()
            labeled_count = data.get("labeled_since_last_train", 0)
            last_trained_at = data.get("last_trained_at", None)
        else:
            labeled_count = 0
            last_trained_at = None
        print(f"HANDLER: labeled_count={labeled_count}, last_trained_at={last_trained_at}")
    except Exception as e:
        print(f"ERROR: Firestore read failed: {e}")
        return

    if labeled_count < MIN_LABELED_COUNT:
        print(json.dumps({
            "status": "skipped",
            "reason": "insufficient_labeled_data",
            "labeled_count": labeled_count,
            "required": MIN_LABELED_COUNT
        }))
        return

    # ── Publish to drift detector ──────────────────────────
    try:
        trigger_payload = {
            "labeled_count": labeled_count,
            "last_trained_at": last_trained_at,
            "triggered_at": datetime.now(timezone.utc).isoformat()
        }
        publisher.publish(NEXT_TOPIC, json.dumps(trigger_payload).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return

    print(json.dumps({
        "status": "triggered",
        "labeled_count": labeled_count,
        "next": "drift_detector"
    }))
