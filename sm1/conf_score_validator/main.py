import os, json, base64
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import pubsub_v1, firestore

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
SM2_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm2-review"

CONFIDENCE_HIGH = float(os.environ.get("CONFIDENCE_HIGH", "0.85"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: SM2_TOPIC={SM2_TOPIC}")
print(f"STARTUP: CONFIDENCE_HIGH={CONFIDENCE_HIGH}")

_publisher = None
_db = None

def get_publisher():
    global _publisher
    if _publisher is None:
        _publisher = pubsub_v1.PublisherClient()
    return _publisher

def get_db():
    global _db
    if _db is None:
        _db = firestore.Client(project=PROJECT_ID, database="(default)")
    return _db

print("STARTUP: lazy singletons registered OK")


@functions_framework.cloud_event
def conf_score_validator(cloud_event):
    """
    POSITION 7: Confidence Score Validator
    - Route by confidence:
      * HIGH (≥0.85) → Return Skills to User + Store completed
      * LOW (<0.85) → Return Skills to User with flag + Send to SM2 for human review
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
    confidence = float(payload.get("confidence", 0))
    skills = payload.get("skills", [])

    if not skills or not isinstance(skills, list):
        print(f"ERROR: invalid skills schema for {file_name}")
        return

    # ── HIGH confidence ≥ 0.85 ────────────────────────────
    # Return Skills to User + Mark as completed
    if confidence >= CONFIDENCE_HIGH:
        try:
            get_db().collection("jd_idempotency").document(doc_id).set({
                "file": file_name,
                "status": "completed",
                "skills": skills,
                "confidence": confidence,
                "timestamp_completed": firestore.SERVER_TIMESTAMP,
            }, merge=True)
            print(f"HANDLER: Firestore completed record stored")

            print(json.dumps({
                "status": "high_confidence",
                "file": file_name,
                "doc_id": doc_id,
                "confidence": round(confidence, 4),
                "skill_count": len(skills),
                "action": "return_to_user",
                "skills": skills
            }))
        except Exception as e:
            print(f"ERROR: Firestore store failed: {e}")
            return

        return

    # ── LOW confidence < 0.85 ──────────────────────────────
    # Return Skills to User (with flag) + Send to SM2 for human review
    else:
        try:
            # Store preliminary skills with pending status
            get_db().collection("jd_idempotency").document(doc_id).set({
                "file": file_name,
                "status": "pending_sm2_review",
                "skills": skills,
                "confidence": confidence,
                "timestamp_sent_to_sm2": firestore.SERVER_TIMESTAMP,
            }, merge=True)
            print(f"HANDLER: Firestore SM2 pending record stored")

            # Publish to SM2 topic for human review
            get_publisher().publish(
                SM2_TOPIC,
                json.dumps(payload).encode("utf-8")
            )
            print(f"HANDLER: published to SM2 topic for HITL review")

            print(json.dumps({
                "status": "low_confidence",
                "file": file_name,
                "doc_id": doc_id,
                "confidence": round(confidence, 4),
                "skill_count": len(skills),
                "action": "return_to_user_with_flag",
                "skills": skills,
                "flag": "pending_human_review",
                "destination": SM2_TOPIC
            }))
        except Exception as e:
            print(f"ERROR: SM2 processing failed: {e}")
            return

        return