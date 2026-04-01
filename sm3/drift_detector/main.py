import os, json, base64
from datetime import datetime, timezone
from collections import Counter
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore, pubsub_v1
import numpy as np
from scipy.stats import entropy

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm3-dataprep"
KL_THRESHOLD = float(os.environ.get("SM3_KL_THRESHOLD", "0.15"))
MAX_DAYS_SINCE_TRAIN = int(os.environ.get("SM3_MAX_DAYS_SINCE_TRAIN", "90"))
TOP_K_SKILLS = int(os.environ.get("SM3_TOP_K_SKILLS", "50"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: KL_THRESHOLD={KL_THRESHOLD}, MAX_DAYS={MAX_DAYS_SINCE_TRAIN}")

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


def _get_skill_distribution(collection_filter, limit=5000):
    """
    Reads skills from jd_labeled collection and returns a Counter of skill frequencies.
    collection_filter: 'baseline' or 'recent' — reads from split=baseline or split=recent
    """
    counter = Counter()
    query = db.collection("jd_labeled").where("split", "==", collection_filter).limit(limit)
    docs = query.stream()
    for doc in docs:
        data = doc.to_dict()
        skills = data.get("skills", [])
        for skill in skills:
            if skill:
                counter[skill.lower().strip()] += 1
    return counter


def _build_prob_vector(counter_a, counter_b, top_k=50):
    """
    Build aligned probability vectors for KL divergence.
    Uses the union of top_k skills from both distributions.
    Adds small epsilon to avoid log(0).
    """
    # Get top_k from each
    top_a = set(s for s, _ in counter_a.most_common(top_k))
    top_b = set(s for s, _ in counter_b.most_common(top_k))
    vocab = sorted(top_a | top_b)

    if not vocab:
        return None, None

    eps = 1e-9
    total_a = sum(counter_a.values()) or 1
    total_b = sum(counter_b.values()) or 1

    p = np.array([counter_a.get(s, 0) / total_a + eps for s in vocab])
    q = np.array([counter_b.get(s, 0) / total_b + eps for s in vocab])

    # Renormalize after epsilon addition
    p = p / p.sum()
    q = q / q.sum()

    return p, q


@functions_framework.cloud_event
def drift_detector(cloud_event):
    """
    SM3 POSITION 2: Drift Detector
    - Computes KL divergence between baseline and recent skill distributions
    - Triggers retrain if KL > threshold OR days since last train >= MAX_DAYS
    - Baseline: jd_labeled docs with split=baseline
    - Recent: jd_labeled docs with split=recent (added since last train)
    """
    print("HANDLER: invoked")

    try:
        raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
        payload = json.loads(raw)
        print(f"HANDLER: payload decoded: {payload}")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    labeled_count = payload.get("labeled_count", 0)
    last_trained_at_str = payload.get("last_trained_at", None)

    # ── Check days since last train ────────────────────────
    days_since_train = 9999
    if last_trained_at_str:
        try:
            last_trained_at = datetime.fromisoformat(last_trained_at_str.replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            days_since_train = (now - last_trained_at).days
            print(f"HANDLER: days_since_train={days_since_train}")
        except Exception as e:
            print(f"WARNING: could not parse last_trained_at: {e}")

    # ── Compute KL divergence ──────────────────────────────
    kl_div = 0.0
    drift_reason = None

    try:
        print("HANDLER: reading baseline skill distribution...")
        baseline = _get_skill_distribution("baseline")
        print(f"HANDLER: baseline skills={len(baseline)} unique")

        print("HANDLER: reading recent skill distribution...")
        recent = _get_skill_distribution("recent")
        print(f"HANDLER: recent skills={len(recent)} unique")

        if not baseline or not recent:
            print("WARNING: one or both distributions empty — forcing retrain by day check")
        else:
            p, q = _build_prob_vector(baseline, recent, top_k=TOP_K_SKILLS)
            if p is not None:
                kl_div = float(entropy(p, q))
                print(f"HANDLER: KL divergence = {kl_div:.4f} (threshold={KL_THRESHOLD})")
    except Exception as e:
        print(f"ERROR: KL computation failed: {e}")

    # ── Decide: retrain or skip ────────────────────────────
    should_retrain = False
    if kl_div >= KL_THRESHOLD:
        should_retrain = True
        drift_reason = f"kl_divergence={kl_div:.4f} >= threshold={KL_THRESHOLD}"
    if days_since_train >= MAX_DAYS_SINCE_TRAIN:
        should_retrain = True
        drift_reason = (drift_reason or "") + f" days_since_train={days_since_train} >= {MAX_DAYS_SINCE_TRAIN}"

    if not should_retrain:
        print(json.dumps({
            "status": "no_drift",
            "kl_divergence": round(kl_div, 4),
            "days_since_train": days_since_train,
            "labeled_count": labeled_count
        }))
        return

    print(f"HANDLER: drift detected — {drift_reason}")

    # ── Publish to data_prep ───────────────────────────────
    try:
        next_payload = {
            "labeled_count": labeled_count,
            "kl_divergence": round(kl_div, 4),
            "days_since_train": days_since_train,
            "drift_reason": drift_reason.strip(),
            "triggered_at": datetime.now(timezone.utc).isoformat()
        }
        publisher.publish(NEXT_TOPIC, json.dumps(next_payload).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return

    print(json.dumps({
        "status": "drift_detected",
        "kl_divergence": round(kl_div, 4),
        "days_since_train": days_since_train,
        "drift_reason": drift_reason.strip(),
        "next": "data_prep"
    }))
