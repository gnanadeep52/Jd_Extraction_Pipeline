import os, json, base64, hashlib
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore, pubsub_v1

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-semantic-dedup"

print(f"STARTUP: PROJECT_ID={PROJECT_ID} REGION={REGION}")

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
def idempotency_check(cloud_event):
    """
    POSITION 4: Idempotency Check
    - Compute MD5 hash on NORMALIZED + ALIAS-RESOLVED text
    - Check if duplicate exists in Firestore
    - If unique: store record and continue
    - If duplicate: mark as duplicate and skip rest of pipeline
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
    job_title = payload.get("job_title", "")
    # Use normalized + alias-resolved text from alias_normalize (CRITICAL for correct hashing)
    jd_text = payload.get("jd_text_normalized", payload.get("jd_text_cleaned", ""))

    if not jd_text:
        print(f"ERROR: empty jd_text for {file_name}")
        return

    # ── Compute hash on normalized text ───────────────────
    try:
        doc_id = hashlib.md5(jd_text.encode()).hexdigest()
        doc_ref = db.collection("jd_idempotency").document(doc_id)
        doc = doc_ref.get()
        print(f"HANDLER: Firestore check OK, exists={doc.exists}")
    except Exception as e:
        print(f"ERROR: Firestore check failed: {e}")
        return

    # ── Check if duplicate ────────────────────────────────
    if doc.exists:
        cached = doc.to_dict()
        print(json.dumps({
            "status": "duplicate",
            "file": file_name,
            "doc_id": doc_id,
            "cached_skills": cached.get("skills", [])
        }))
        return

    # ── Mark as processing (unique record) ────────────────
    try:
        doc_ref.set({
            "file": file_name,
            "job_title": job_title,
            "status": "processing",
            "doc_id": doc_id,
            "timestamp_created": firestore.SERVER_TIMESTAMP
        })
        print(f"HANDLER: Firestore write OK")
    except Exception as e:
        print(f"ERROR: Firestore write failed: {e}")
        return

    # ── Publish to next step (Semantic Dedup - Position 5) ──
    try:
        next_payload = {
            "file": file_name,
            "job_title": job_title,
            "jd_text": payload.get("jd_text", ""),
            "jd_text_cleaned": payload.get("jd_text_cleaned", ""),
            "jd_text_normalized": jd_text,
            "doc_id": doc_id,
        }
        publisher.publish(NEXT_TOPIC, json.dumps(next_payload).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return

    print(json.dumps({
        "status": "unique",
        "file": file_name,
        "doc_id": doc_id,
        "published": NEXT_TOPIC
    }))