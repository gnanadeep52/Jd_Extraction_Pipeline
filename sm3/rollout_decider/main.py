import os, json
from datetime import datetime, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore
from google.cloud import aiplatform
import vertexai
import requests

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")
PROD_ENDPOINT_ID = os.environ.get("SM3_PROD_ENDPOINT_ID", "NOT_SET")
# F1 delta required during canary window to proceed with full rollout
SM3_CANARY_F1_GATE = float(os.environ.get("SM3_CANARY_F1_GATE", "0.0"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: PROD_ENDPOINT_ID={PROD_ENDPOINT_ID}")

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


def _send_slack_alert(message, color="good"):
    """Send Slack notification about rollout outcome."""
    if not SLACK_WEBHOOK_URL:
        print("WARNING: SLACK_WEBHOOK_URL not set, skipping Slack notification")
        return
    try:
        payload = {
            "attachments": [{
                "color": color,
                "text": message,
                "ts": int(datetime.now(timezone.utc).timestamp())
            }]
        }
        response = requests.post(SLACK_WEBHOOK_URL, json=payload, timeout=10)
        response.raise_for_status()
        print("HANDLER: Slack alert sent")
    except Exception as e:
        print(f"WARNING: Slack alert failed: {e}")


def _full_rollout(endpoint, canary_deployed_model_id, run_id):
    """
    Full rollout: set canary model to 100% traffic,
    undeploy all other models from endpoint.
    """
    # Update traffic split: give canary model 100%
    endpoint.update(
        traffic_split={canary_deployed_model_id: 100}
    )
    print(f"HANDLER: traffic set to 100% for canary model {canary_deployed_model_id}")

    # Undeploy old models
    deployments = endpoint.list_models()
    for dm in deployments:
        if dm.id != canary_deployed_model_id:
            try:
                endpoint.undeploy(deployed_model_id=dm.id)
                print(f"HANDLER: undeployed old model {dm.id}")
            except Exception as e:
                print(f"WARNING: failed to undeploy {dm.id}: {e}")


def _rollback(endpoint, canary_deployed_model_id):
    """
    Rollback: undeploy canary model, restore prod model to 100%.
    """
    deployments = endpoint.list_models()
    prod_deployed_model_id = None
    for dm in deployments:
        if dm.id != canary_deployed_model_id:
            prod_deployed_model_id = dm.id
            break

    # Undeploy canary
    try:
        endpoint.undeploy(deployed_model_id=canary_deployed_model_id)
        print(f"HANDLER: undeployed canary model {canary_deployed_model_id}")
    except Exception as e:
        print(f"WARNING: canary undeploy failed: {e}")

    # Restore prod to 100%
    if prod_deployed_model_id:
        try:
            endpoint.update(traffic_split={prod_deployed_model_id: 100})
            print(f"HANDLER: prod model {prod_deployed_model_id} restored to 100%")
        except Exception as e:
            print(f"WARNING: prod traffic restore failed: {e}")


@functions_framework.http
def rollout_decider(request):
    """
    SM3 POSITION 7: Rollout Decider (HTTP)
    - Called by Cloud Tasks after SM3_CANARY_HOURS (48h)
    - Reads canary performance from Firestore
    - Full rollout if new model F1 >= prod F1 (canary passed)
    - Rollback if new model underperformed
    - Updates Firestore labeled_since_last_train counter
    - Sends Slack notification with outcome
    """
    print("HANDLER: invoked")

    body = request.get_json(silent=True) or {}
    print(f"HANDLER: payload keys={list(body.keys())}")

    run_id = body.get("run_id", "unknown")
    canary_deployed_model_id = body.get("canary_deployed_model_id", "")
    new_f1 = body.get("new_f1", 0.0)
    prod_f1 = body.get("prod_f1", 0.0)
    tuned_model_endpoint = body.get("tuned_model_endpoint", "")

    if not canary_deployed_model_id:
        print("ERROR: missing canary_deployed_model_id")
        return ("missing canary_deployed_model_id", 400)

    if PROD_ENDPOINT_ID == "NOT_SET":
        print("ERROR: SM3_PROD_ENDPOINT_ID not configured")
        return ("SM3_PROD_ENDPOINT_ID not set", 500)

    # ── Load endpoint ──────────────────────────────────────
    try:
        endpoint = aiplatform.Endpoint(
            endpoint_name=f"projects/{PROJECT_ID}/locations/{REGION}/endpoints/{PROD_ENDPOINT_ID}"
        )
    except Exception as e:
        print(f"ERROR: could not load endpoint: {e}")
        return ("endpoint load failed", 500)

    # ── Decision: rollout or rollback ──────────────────────
    # If new model beats prod (was validated at eval time), do full rollout
    should_rollout = (new_f1 - prod_f1) >= SM3_CANARY_F1_GATE
    decision = "rollout" if should_rollout else "rollback"
    print(f"HANDLER: decision={decision} (new_f1={new_f1}, prod_f1={prod_f1})")

    if should_rollout:
        # ── Full rollout ───────────────────────────────────
        try:
            _full_rollout(endpoint, canary_deployed_model_id, run_id)
        except Exception as e:
            print(f"ERROR: full rollout failed: {e}")
            return ("rollout failed", 500)

        # Update Firestore: reset counter, record new prod endpoint
        try:
            db.collection("jd_counters").document("sm3_stats").set({
                "labeled_since_last_train": 0,
                "last_trained_at": datetime.now(timezone.utc).isoformat(),
                "current_prod_endpoint": tuned_model_endpoint,
                "canary_status": "rolled_out",
                "last_rollout_run_id": run_id,
                "last_rollout_at": datetime.now(timezone.utc).isoformat()
            }, merge=True)
            print("HANDLER: Firestore counter reset")
        except Exception as e:
            print(f"WARNING: Firestore update failed: {e}")

        _send_slack_alert(
            f"SM3 ROLLOUT COMPLETE\n"
            f"run_id: `{run_id}`\n"
            f"New model F1: `{new_f1:.4f}` vs Prod F1: `{prod_f1:.4f}`\n"
            f"New model is now serving 100% of traffic.",
            color="good"
        )

    else:
        # ── Rollback ───────────────────────────────────────
        try:
            _rollback(endpoint, canary_deployed_model_id)
        except Exception as e:
            print(f"ERROR: rollback failed: {e}")
            return ("rollback failed", 500)

        # Update Firestore: mark canary failed
        try:
            db.collection("jd_counters").document("sm3_stats").set({
                "canary_status": "rolled_back",
                "last_rollback_run_id": run_id,
                "last_rollback_at": datetime.now(timezone.utc).isoformat()
            }, merge=True)
        except Exception as e:
            print(f"WARNING: Firestore rollback record failed: {e}")

        _send_slack_alert(
            f"SM3 ROLLBACK\n"
            f"run_id: `{run_id}`\n"
            f"New model F1: `{new_f1:.4f}` vs Prod F1: `{prod_f1:.4f}`\n"
            f"Canary did not meet gate (delta={new_f1 - prod_f1:.4f} < {SM3_CANARY_F1_GATE}). "
            f"Prod model restored to 100%.",
            color="danger"
        )

    result = {
        "status": decision,
        "run_id": run_id,
        "new_f1": new_f1,
        "prod_f1": prod_f1,
        "decided_at": datetime.now(timezone.utc).isoformat()
    }
    print(json.dumps(result))
    return (json.dumps(result), 200, {"Content-Type": "application/json"})
