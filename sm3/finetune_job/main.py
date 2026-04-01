import os, json, base64
from datetime import datetime, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import pubsub_v1, firestore, tasks_v2
import vertexai
from vertexai.preview.tuning import sft

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm3-evaluate"
BASE_MODEL = os.environ.get("SM3_BASE_MODEL", "gemini-2.5-flash")
SM3_FINETUNE_EPOCHS = int(os.environ.get("SM3_FINETUNE_EPOCHS", "3"))
SM3_POLL_QUEUE = f"projects/{PROJECT_ID}/locations/{REGION}/queues/jd-sm3-poll-queue"
SM3_POLL_URL = os.environ.get("SM3_POLL_URL", "")  # URL of this function for re-poll

print(f"STARTUP: PROJECT_ID={PROJECT_ID}, REGION={REGION}")
print(f"STARTUP: BASE_MODEL={BASE_MODEL}, EPOCHS={SM3_FINETUNE_EPOCHS}")
if not SM3_POLL_URL:
    print("STARTUP WARNING: SM3_POLL_URL is not set — Cloud Tasks polling will fail after job submission")

try:
    vertexai.init(project=PROJECT_ID, location=REGION)
    print("STARTUP: Vertex AI init OK")
except Exception as e:
    print(f"STARTUP ERROR: Vertex AI init failed: {e}")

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

try:
    tasks_client = tasks_v2.CloudTasksClient()
    print("STARTUP: Cloud Tasks client OK")
except Exception as e:
    print(f"STARTUP ERROR: Cloud Tasks init failed: {e}")
    tasks_client = None


def _schedule_poll(payload, delay_seconds=300):
    """Schedules a re-poll of this function via Cloud Tasks (every 5 min)."""
    import time
    from google.protobuf import timestamp_pb2

    schedule_time = int(time.time()) + delay_seconds
    task = {
        "http_request": {
            "http_method": tasks_v2.HttpMethod.POST,
            "url": SM3_POLL_URL,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(payload).encode("utf-8")
        },
        "schedule_time": {
            "seconds": schedule_time,
            "nanos": 0
        }
    }
    tasks_client.create_task(request={"parent": SM3_POLL_QUEUE, "task": task})
    print(f"HANDLER: poll scheduled in {delay_seconds}s")


@functions_framework.http
def finetune_job(request):
    """
    SM3 POSITION 4: Fine-Tune Job
    - On first call (no tuning_job_name): submits Vertex AI SFT job
    - On re-poll calls (has tuning_job_name): checks job state
    - When SUCCEEDED: publishes model endpoint to jd-sm3-evaluate
    - When FAILED: logs error, writes Firestore alert
    - Uses Cloud Tasks for polling every 5 minutes
    """
    print("HANDLER: invoked")

    # Accept both Pub/Sub cloud events AND Cloud Tasks HTTP polls
    content_type = request.content_type or ""
    body = request.get_json(silent=True) or {}

    # Unwrap Pub/Sub envelope if present
    if "message" in body:
        try:
            raw = base64.b64decode(body["message"]["data"]).decode("utf-8")
            payload = json.loads(raw)
        except Exception as e:
            print(f"ERROR: decode failed: {e}")
            return ("decode error", 400)
    else:
        payload = body

    print(f"HANDLER: payload keys={list(payload.keys())}")

    run_id = payload.get("run_id", "unknown")
    train_gcs_uri = payload.get("train_gcs_uri", "")
    val_gcs_uri = payload.get("val_gcs_uri", "")
    tuning_job_name = payload.get("tuning_job_name", None)

    # ── POLL MODE: check existing job ─────────────────────
    if tuning_job_name:
        print(f"HANDLER: poll mode — checking job {tuning_job_name}")
        try:
            job = sft.SupervisedTuningJob(tuning_job_name)
            state = job.state.name  # e.g. JOB_STATE_SUCCEEDED / JOB_STATE_FAILED / JOB_STATE_RUNNING
            print(f"HANDLER: job state={state}")
        except Exception as e:
            print(f"ERROR: could not fetch job state: {e}")
            return ("job fetch error", 500)

        if state == "JOB_STATE_SUCCEEDED":
            tuned_model_endpoint = job.tuned_model_endpoint_name
            print(f"HANDLER: job succeeded, endpoint={tuned_model_endpoint}")

            # Update Firestore
            try:
                db.collection("jd_counters").document("sm3_stats").set({
                    "pending_tuning_job": None,
                    "last_tuning_job": tuning_job_name,
                    "last_tuned_endpoint": tuned_model_endpoint,
                    "tuning_succeeded_at": datetime.now(timezone.utc).isoformat()
                }, merge=True)
            except Exception as e:
                print(f"WARNING: Firestore update failed: {e}")

            # Publish to evaluator
            try:
                next_payload = {
                    **payload,
                    "tuned_model_endpoint": tuned_model_endpoint,
                    "tuning_job_name": tuning_job_name
                }
                publisher.publish(NEXT_TOPIC, json.dumps(next_payload).encode("utf-8"))
                print(f"HANDLER: published to {NEXT_TOPIC}")
            except Exception as e:
                print(f"ERROR: publish failed: {e}")
                return ("publish error", 500)

            return (json.dumps({"status": "succeeded", "endpoint": tuned_model_endpoint}), 200,
                    {"Content-Type": "application/json"})

        elif state in ("JOB_STATE_FAILED", "JOB_STATE_CANCELLED"):
            print(f"HANDLER: job {state} — writing alert to Firestore")
            try:
                db.collection("jd_counters").document("sm3_stats").set({
                    "pending_tuning_job": None,
                    "last_tuning_failed_at": datetime.now(timezone.utc).isoformat(),
                    "last_tuning_failure_reason": state
                }, merge=True)
            except Exception as e:
                print(f"WARNING: Firestore alert write failed: {e}")
            return (json.dumps({"status": state}), 200, {"Content-Type": "application/json"})

        else:
            # Still running — re-schedule poll
            print(f"HANDLER: job still running ({state}) — scheduling re-poll")
            try:
                _schedule_poll(payload, delay_seconds=300)
            except Exception as e:
                print(f"WARNING: re-poll scheduling failed: {e}")
            return (json.dumps({"status": "polling", "job_state": state}), 200,
                    {"Content-Type": "application/json"})

    # ── SUBMIT MODE: start new tuning job ─────────────────
    if not train_gcs_uri or not val_gcs_uri:
        print("ERROR: missing train_gcs_uri or val_gcs_uri")
        return ("missing GCS URIs", 400)

    print(f"HANDLER: submitting SFT job for run_id={run_id}")
    print(f"HANDLER: train={train_gcs_uri}, val={val_gcs_uri}")

    try:
        tuning_job = sft.train(
            source_model=BASE_MODEL,
            train_dataset=train_gcs_uri,
            validation_dataset=val_gcs_uri,
            epochs=SM3_FINETUNE_EPOCHS,
            adapter_size=4,
            tuned_model_display_name=f"jd-skills-{run_id}"
        )
        tuning_job_name = tuning_job.resource_name
        print(f"HANDLER: SFT job submitted: {tuning_job_name}")
    except Exception as e:
        print(f"ERROR: SFT job submission failed: {e}")
        return ("SFT submit failed", 500)

    # Record in Firestore
    try:
        db.collection("jd_counters").document("sm3_stats").set({
            "pending_tuning_job": tuning_job_name,
            "tuning_started_at": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id
        }, merge=True)
    except Exception as e:
        print(f"WARNING: Firestore record failed: {e}")

    # Schedule first poll
    try:
        poll_payload = {**payload, "tuning_job_name": tuning_job_name}
        _schedule_poll(poll_payload, delay_seconds=300)
    except Exception as e:
        print(f"WARNING: poll scheduling failed: {e}")

    return (json.dumps({
        "status": "submitted",
        "tuning_job_name": tuning_job_name,
        "run_id": run_id
    }), 200, {"Content-Type": "application/json"})
