import os, json, base64
from datetime import datetime, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore, storage, pubsub_v1

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
SM3_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm3-trigger"
ROW_COUNTER_THRESHOLD = int(os.environ.get("ROW_COUNTER_THRESHOLD", "500"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: SM3_TOPIC={SM3_TOPIC}")
print(f"STARTUP: ROW_COUNTER_THRESHOLD={ROW_COUNTER_THRESHOLD}")

try:
    db = firestore.Client(project=PROJECT_ID, database="(default)")
    print("STARTUP: Firestore client OK")
except Exception as e:
    print(f"STARTUP ERROR: Firestore failed: {e}")
    db = None

try:
    gcs = storage.Client(project=PROJECT_ID)
    print("STARTUP: GCS client OK")
except Exception as e:
    print(f"STARTUP ERROR: GCS failed: {e}")
    gcs = None

try:
    publisher = pubsub_v1.PublisherClient()
    print("STARTUP: PubSub client OK")
except Exception as e:
    print(f"STARTUP ERROR: PubSub failed: {e}")
    publisher = None


@functions_framework.http
def review_callback(request):
    """
    SM2: Review Callback Handler — called via HTTP from Slack buttons / review form
    - approve / edit: store to jd_labeled, increment counter, trigger SM3 if >= threshold
    - reject: store to jd_rejected
    """
    print("HANDLER: invoked")

    # ── Parse request ─────────────────────────────────────
    doc_id = request.args.get("doc_id")
    action = request.args.get("action")
    edited_skills = None

    # Fall back to JSON body (used by review form POST)
    if not doc_id or not action:
        body = request.get_json(silent=True) or {}
        doc_id = doc_id or body.get("doc_id")
        action = action or body.get("action")
        edited_skills = body.get("skills", None)

    print(f"HANDLER: doc_id={doc_id} action={action}")

    if not doc_id or not action:
        print("ERROR: missing doc_id or action")
        return ("Missing doc_id or action", 400)

    # ── Get review record from Firestore ──────────────────
    try:
        doc_ref = db.collection("jd_reviews").document(doc_id)
        doc = doc_ref.get()

        if not doc.exists:
            print(f"ERROR: doc {doc_id} not found")
            return (f"Review {doc_id} not found", 404)

        review = doc.to_dict()

        if review.get("status") != "pending":
            print(f"HANDLER: doc {doc_id} already actioned, status={review.get('status')}")
            return (f"Already actioned: {review.get('status')}", 200)

    except Exception as e:
        print(f"ERROR: Firestore get failed: {e}")
        return ("Firestore error", 500)

    # ── Handle approve / edit ─────────────────────────────
    if action in ("approve", "edit"):
        try:
            final_skills = edited_skills if edited_skills else review.get("skills", [])

            transaction = db.transaction()

            @firestore.transactional
            def _approve_transaction(transaction):
                transaction.update(doc_ref, {
                    "status": "approved",
                    "final_skills": final_skills,
                    "actioned_at": datetime.now(timezone.utc).isoformat()
                })

                labeled_ref = db.collection("jd_labeled").document(doc_id)
                transaction.set(labeled_ref, {
                    "file": review.get("file"),
                    "doc_id": doc_id,
                    "skills": final_skills,
                    "confidence": review.get("confidence"),
                    "jd_text": review.get("jd_text"),
                    "status": "approved",
                    "split": "recent",
                    "approved_at": datetime.now(timezone.utc).isoformat()
                })

                sm3_ref = db.collection("jd_counters").document("sm3_stats")
                transaction.set(sm3_ref, {"labeled_since_last_train": firestore.Increment(1)}, merge=True)

            _approve_transaction(transaction)
            print(f"HANDLER: approved, skills stored, counter incremented")

            # Store to GCS labeled bucket
            try:
                bucket = gcs.bucket(os.environ.get("GCS_LABELED_BUCKET", f"{PROJECT_ID}-jd-labeled"))
                blob = bucket.blob(f"approved/{review.get('file', doc_id)}.json")
                blob.upload_from_string(
                    json.dumps({
                        "file": review.get("file"),
                        "doc_id": doc_id,
                        "skills": final_skills,
                        "confidence": review.get("confidence"),
                        "approved_at": datetime.now(timezone.utc).isoformat()
                    }, indent=2),
                    content_type="application/json"
                )
                print(f"HANDLER: stored to GCS labeled bucket")
            except Exception as e:
                print(f"WARNING: GCS store failed: {e}")

            # Check row counter — trigger SM3 if >= threshold
            counter_doc = db.collection("jd_counters").document("sm3_stats").get()
            count = counter_doc.to_dict().get("labeled_since_last_train", 0) if counter_doc.exists else 0
            print(f"HANDLER: labeled count={count}")

            if count >= ROW_COUNTER_THRESHOLD:
                try:
                    publisher.publish(SM3_TOPIC, json.dumps({
                        "trigger": "row_counter",
                        "count": count,
                        "doc_id": doc_id
                    }).encode("utf-8"))
                    print(f"HANDLER: published to SM3, count={count}")
                except Exception as e:
                    print(f"WARNING: SM3 publish failed: {e}")

        except Exception as e:
            print(f"ERROR: approve failed: {e}")
            return ("Approve failed", 500)

        print(json.dumps({"status": "approved", "doc_id": doc_id, "skills_count": len(final_skills)}))
        return (json.dumps({"status": "approved", "doc_id": doc_id}), 200, {"Content-Type": "application/json"})

    # ── Handle reject ─────────────────────────────────────
    elif action == "reject":
        try:
            doc_ref.update({
                "status": "rejected",
                "actioned_at": datetime.now(timezone.utc).isoformat()
            })
            print(f"HANDLER: marked as rejected")

            try:
                bucket = gcs.bucket(os.environ.get("GCS_REJECTED_BUCKET", f"{PROJECT_ID}-jd-rejected"))
                blob = bucket.blob(f"rejected/{review.get('file', doc_id)}.json")
                blob.upload_from_string(
                    json.dumps({
                        "file": review.get("file"),
                        "doc_id": doc_id,
                        "skills": review.get("skills"),
                        "confidence": review.get("confidence"),
                        "reason": "manual_reject",
                        "rejected_at": datetime.now(timezone.utc).isoformat()
                    }, indent=2),
                    content_type="application/json"
                )
                print(f"HANDLER: stored to GCS rejected bucket")
            except Exception as e:
                print(f"WARNING: GCS store failed: {e}")

        except Exception as e:
            print(f"ERROR: reject failed: {e}")
            return ("Reject failed", 500)

        print(json.dumps({"status": "rejected", "doc_id": doc_id}))
        return (json.dumps({"status": "rejected", "doc_id": doc_id}), 200, {"Content-Type": "application/json"})

    else:
        print(f"ERROR: unknown action={action}")
        return (f"Unknown action: {action}", 400)


@functions_framework.http
def review_timeout(request):
    """
    SM2: Review Timeout Handler — called via HTTP from Cloud Tasks after 24h
    - Mark review as expired if still pending
    - Store to GCS expired bucket
    """
    print("TIMEOUT HANDLER: invoked")

    try:
        body = request.get_json(silent=True) or {}
        doc_id = body.get("doc_id")
        file_name = body.get("file_name")

        if not doc_id:
            print("TIMEOUT: missing doc_id")
            return ("Missing doc_id", 400)

        print(f"TIMEOUT HANDLER: doc_id={doc_id}")

        doc_ref = db.collection("jd_reviews").document(doc_id)
        doc = doc_ref.get()

        if not doc.exists:
            print(f"TIMEOUT: doc {doc_id} not found")
            return (f"Review {doc_id} not found", 404)

        review = doc.to_dict()
        if review.get("status") != "pending":
            print(f"TIMEOUT: doc {doc_id} already actioned, status={review.get('status')}")
            return ("Already actioned", 200)

        # Mark as expired
        doc_ref.update({
            "status": "expired",
            "expired_at": datetime.now(timezone.utc).isoformat()
        })
        print(f"TIMEOUT: doc {doc_id} marked expired")

        # Store to GCS expired bucket
        try:
            bucket = gcs.bucket(os.environ.get("GCS_REJECTED_BUCKET", f"{PROJECT_ID}-jd-rejected"))
            blob = bucket.blob(f"expired/{file_name}.json")
            blob.upload_from_string(
                json.dumps({
                    "file": review.get("file"),
                    "doc_id": doc_id,
                    "skills": review.get("skills"),
                    "confidence": review.get("confidence"),
                    "reason": "24h_timeout",
                    "expired_at": datetime.now(timezone.utc).isoformat()
                }, indent=2),
                content_type="application/json"
            )
            print(f"TIMEOUT: stored to GCS expired bucket")
        except Exception as e:
            print(f"WARNING: GCS store failed: {e}")

        print(json.dumps({"status": "expired", "doc_id": doc_id}))
        return (json.dumps({"status": "expired", "doc_id": doc_id}), 200, {"Content-Type": "application/json"})

    except Exception as e:
        print(f"TIMEOUT ERROR: {e}")
        return ("Internal error", 500)
