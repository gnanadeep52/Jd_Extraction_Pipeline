import os, json, base64, time
from datetime import datetime, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import pubsub_v1, firestore, tasks_v2
import vertexai
from google.cloud import aiplatform

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm3-rollout"
PROD_ENDPOINT_ID = os.environ.get("SM3_PROD_ENDPOINT_ID", "NOT_SET")  # numeric endpoint ID
SM3_CANARY_TRAFFIC_PCT = int(os.environ.get("SM3_CANARY_TRAFFIC_PCT", "10"))
SM3_ROLLOUT_QUEUE = f"projects/{PROJECT_ID}/locations/{REGION}/queues/jd-sm3-rollout-queue"
SM3_ROLLOUT_DECIDER_URL = os.environ.get("SM3_ROLLOUT_DECIDER_URL", "")
SM3_CANARY_HOURS = int(os.environ.get("SM3_CANARY_HOURS", "48"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: PROD_ENDPOINT_ID={PROD_ENDPOINT_ID}")
print(f"STARTUP: CANARY_TRAFFIC_PCT={SM3_CANARY_TRAFFIC_PCT}%, CANARY_HOURS={SM3_CANARY_HOURS}h")

try:
    vertexai.init(project=PROJECT_ID, location=REGION)
    aiplatform.init(project=PROJECT_ID, location=REGION)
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


@functions_framework.cloud_event
def canary_deploy(cloud_event):
    """
    SM3 POSITION 6: Canary Deploy
    - Deploys the new tuned model to the production Vertex AI Endpoint at SM3_CANARY_TRAFFIC_PCT (10%)
    - Production model keeps remaining traffic (90%)
    - Schedules a Cloud Tasks HTTP call to rollout_decider after SM3_CANARY_HOURS (48h)
    - Records canary state in Firestore
    """
    print("HANDLER: invoked")

    try:
        raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
        payload = json.loads(raw)
        print(f"HANDLER: payload keys={list(payload.keys())}")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    tuned_model_endpoint = payload.get("tuned_model_endpoint", "")
    run_id = payload.get("run_id", "unknown")
    new_f1 = payload.get("new_f1", 0.0)
    prod_f1 = payload.get("prod_f1", 0.0)

    if not tuned_model_endpoint:
        print("ERROR: missing tuned_model_endpoint")
        return

    if PROD_ENDPOINT_ID == "NOT_SET":
        print("ERROR: SM3_PROD_ENDPOINT_ID not configured")
        return

    # ── Get the new model ID from the tuning job endpoint ──
    # tuned_model_endpoint is like: projects/.../locations/.../models/123456789
    # We need the model resource name for deployment
    new_model_resource = tuned_model_endpoint
    print(f"HANDLER: new model resource: {new_model_resource}")

    # ── Deploy new model to endpoint with canary traffic ───
    try:
        endpoint = aiplatform.Endpoint(
            endpoint_name=f"projects/{PROJECT_ID}/locations/{REGION}/endpoints/{PROD_ENDPOINT_ID}"
        )

        # Get current deployed models to set prod traffic
        current_deployments = endpoint.list_models()
        canary_pct = SM3_CANARY_TRAFFIC_PCT
        prod_pct = 100 - canary_pct

        print(f"HANDLER: deploying new model at {canary_pct}% traffic")
        new_model = aiplatform.Model(model_name=new_model_resource)
        endpoint.deploy(
            model=new_model,
            deployed_model_display_name=f"canary-{run_id}",
            traffic_percentage=canary_pct,
            machine_type="n1-standard-2",
            min_replica_count=1,
            max_replica_count=2,
        )
        print(f"HANDLER: canary model deployed at {canary_pct}% traffic")

        # Get the new deployed model ID for rollback use
        updated_deployments = endpoint.list_models()
        canary_deployed_model_id = None
        for dm in updated_deployments:
            if dm.display_name == f"canary-{run_id}":
                canary_deployed_model_id = dm.id
                break
        print(f"HANDLER: canary_deployed_model_id={canary_deployed_model_id}")

    except Exception as e:
        print(f"ERROR: canary deployment failed: {e}")
        return

    # ── Record canary state in Firestore ───────────────────
    canary_started_at = datetime.now(timezone.utc).isoformat()
    try:
        db.collection("jd_counters").document("sm3_stats").set({
            "canary_run_id": run_id,
            "canary_model_endpoint": tuned_model_endpoint,
            "canary_deployed_model_id": canary_deployed_model_id,
            "canary_traffic_pct": canary_pct,
            "canary_new_f1": new_f1,
            "canary_prod_f1": prod_f1,
            "canary_started_at": canary_started_at,
            "canary_status": "active"
        }, merge=True)
        print(f"HANDLER: canary state recorded in Firestore")
    except Exception as e:
        print(f"WARNING: Firestore canary record failed: {e}")

    # ── Schedule rollout_decider after SM3_CANARY_HOURS ────
    try:
        schedule_seconds = int(time.time()) + (SM3_CANARY_HOURS * 3600)
        rollout_payload = {
            **payload,
            "canary_deployed_model_id": canary_deployed_model_id,
            "canary_started_at": canary_started_at,
            "canary_traffic_pct": canary_pct
        }
        task = {
            "http_request": {
                "http_method": tasks_v2.HttpMethod.POST,
                "url": SM3_ROLLOUT_DECIDER_URL,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps(rollout_payload).encode("utf-8")
            },
            "schedule_time": {"seconds": schedule_seconds, "nanos": 0}
        }
        tasks_client.create_task(request={"parent": SM3_ROLLOUT_QUEUE, "task": task})
        print(f"HANDLER: rollout_decider scheduled in {SM3_CANARY_HOURS}h")
    except Exception as e:
        print(f"ERROR: rollout scheduling failed: {e}")
        return

    print(json.dumps({
        "status": "canary_active",
        "run_id": run_id,
        "canary_traffic_pct": canary_pct,
        "canary_deployed_model_id": canary_deployed_model_id,
        "rollout_in_hours": SM3_CANARY_HOURS,
        "new_f1": new_f1,
        "prod_f1": prod_f1
    }))
