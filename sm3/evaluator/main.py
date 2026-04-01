import os, json, base64
from datetime import datetime, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import pubsub_v1, firestore, storage
import vertexai
from vertexai.generative_models import GenerativeModel

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm3-canary"
GCS_LABELED_BUCKET = os.environ.get("GCS_LABELED_BUCKET", f"{PROJECT_ID}-jd-labeled")
SM3_EVAL_BUCKET = os.environ.get("SM3_EVAL_BUCKET", f"{PROJECT_ID}-jd-eval")
PROD_MODEL_ENDPOINT = os.environ.get("FINETUNED_MODEL_ENDPOINT", "NOT_SET")
SM3_MIN_F1_DELTA = float(os.environ.get("SM3_MIN_F1_DELTA", "0.02"))  # new must beat prod by >=2%

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: SM3_EVAL_BUCKET={SM3_EVAL_BUCKET}")
print(f"STARTUP: SM3_MIN_F1_DELTA={SM3_MIN_F1_DELTA}")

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


EVAL_PROMPT_TEMPLATE = """You are an expert technical recruiter and skill extraction engine.

Extract ALL technical skills from the job description below.

What to include:
- Programming languages -> Python, Java, Go, TypeScript
- Frameworks -> FastAPI, React, Spring Boot, PyTorch
- Cloud services -> AWS, Vertex AI, Azure OpenAI, BigQuery
- Databases -> PostgreSQL, MongoDB, Redis, Elasticsearch
- DevOps tools -> Docker, Kubernetes, Terraform, GitHub Actions
- AI/ML -> LLMs, RAG, Fine-tuning, Embeddings, MLOps
- Engineering methods -> CI/CD, Agile, TDD, Microservices

Rules:
- Extract ONLY technical skills (no soft skills)
- Extract ONLY from the JD (no assumptions)
- Use canonical names
- 1-4 words per skill
- Return ONLY valid JSON

Return format:
{{
  "technical_skills": ["Python", "FastAPI", "PostgreSQL"]
}}

Job Description:
{jd_text}"""


def _extract_skills_from_response(raw_text):
    """Parse model response JSON -> list of skills (lowercase for comparison)."""
    raw_text = raw_text.strip()
    if "```json" in raw_text:
        raw_text = raw_text.split("```json")[1].split("```")[0].strip()
    elif "```" in raw_text:
        parts = raw_text.split("```")
        raw_text = parts[1].strip()
        if raw_text.startswith("json"):
            raw_text = raw_text[4:].strip()

    start = raw_text.find("{")
    end = raw_text.rfind("}") + 1
    if start != -1 and end > start:
        raw_text = raw_text[start:end]

    result = json.loads(raw_text)
    skills = result.get("technical_skills", [])
    return [s.lower().strip() for s in skills if s]


def _compute_f1(predicted, ground_truth):
    """Token-level F1 between two skill sets."""
    pred_set = set(predicted)
    true_set = set(ground_truth)

    if not pred_set and not true_set:
        return 1.0
    if not pred_set or not true_set:
        return 0.0

    tp = len(pred_set & true_set)
    precision = tp / len(pred_set) if pred_set else 0.0
    recall = tp / len(true_set) if true_set else 0.0

    if precision + recall == 0:
        return 0.0
    return 2 * precision * recall / (precision + recall)


def _load_eval_set():
    """
    Loads eval set from GCS bucket SM3_EVAL_BUCKET.
    Each .json file should have: {"jd_text": "...", "skills": [...]}
    Returns list of {"jd_text": str, "skills": [str]} dicts.
    """
    examples = []
    bucket = gcs.bucket(SM3_EVAL_BUCKET)
    blobs = list(bucket.list_blobs())
    print(f"HANDLER: found {len(blobs)} files in eval bucket")

    for blob in blobs:
        if not blob.name.endswith(".json"):
            continue
        try:
            content = json.loads(blob.download_as_text())
            jd_text = content.get("jd_text", "")
            skills = content.get("skills", [])
            if jd_text and skills:
                examples.append({
                    "jd_text": jd_text,
                    "skills": [s.lower().strip() for s in skills]
                })
        except Exception as e:
            print(f"WARNING: could not load eval file {blob.name}: {e}")

    return examples


def _evaluate_model(model_endpoint, eval_examples):
    """Run model on all eval examples, return mean F1."""
    try:
        model = GenerativeModel(model_endpoint)
    except Exception as e:
        print(f"ERROR: could not load model {model_endpoint}: {e}")
        return 0.0

    f1_scores = []
    for ex in eval_examples:
        try:
            prompt = EVAL_PROMPT_TEMPLATE.format(jd_text=ex["jd_text"])
            response = model.generate_content(
                prompt,
                generation_config={"temperature": 0.2, "max_output_tokens": 512}
            )
            predicted = _extract_skills_from_response(response.text)
            f1 = _compute_f1(predicted, ex["skills"])
            f1_scores.append(f1)
        except Exception as e:
            print(f"WARNING: inference failed for one example: {e}")
            f1_scores.append(0.0)

    if not f1_scores:
        return 0.0
    return sum(f1_scores) / len(f1_scores)


@functions_framework.cloud_event
def evaluator(cloud_event):
    """
    SM3 POSITION 5: Evaluator
    - Loads eval set from GCS (user-populated)
    - Runs both new tuned model and prod model on eval set
    - Computes mean F1 for each
    - If new F1 >= prod F1 + SM3_MIN_F1_DELTA -> publish to canary
    - Else -> log and stop (no canary deployment)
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

    if not tuned_model_endpoint:
        print("ERROR: missing tuned_model_endpoint")
        return

    # ── Load eval set ──────────────────────────────────────
    try:
        eval_examples = _load_eval_set()
        print(f"HANDLER: loaded {len(eval_examples)} eval examples")
    except Exception as e:
        print(f"ERROR: eval set load failed: {e}")
        return

    if len(eval_examples) < 1:
        print("ERROR: eval set is empty — populate GCS eval bucket before retraining")
        return

    # ── Evaluate new model ─────────────────────────────────
    print(f"HANDLER: evaluating NEW model: {tuned_model_endpoint}")
    new_f1 = _evaluate_model(tuned_model_endpoint, eval_examples)
    print(f"HANDLER: new model F1 = {new_f1:.4f}")

    # ── Evaluate prod model ────────────────────────────────
    print(f"HANDLER: evaluating PROD model: {PROD_MODEL_ENDPOINT}")
    prod_f1 = _evaluate_model(PROD_MODEL_ENDPOINT, eval_examples)
    print(f"HANDLER: prod model F1 = {prod_f1:.4f}")

    # ── Decision ───────────────────────────────────────────
    delta = new_f1 - prod_f1
    should_canary = delta >= SM3_MIN_F1_DELTA

    print(json.dumps({
        "run_id": run_id,
        "new_f1": round(new_f1, 4),
        "prod_f1": round(prod_f1, 4),
        "delta": round(delta, 4),
        "threshold": SM3_MIN_F1_DELTA,
        "decision": "canary" if should_canary else "no_deploy"
    }))

    # Store eval result in Firestore
    try:
        db.collection("jd_counters").document("sm3_stats").set({
            "last_eval_run_id": run_id,
            "last_eval_new_f1": round(new_f1, 4),
            "last_eval_prod_f1": round(prod_f1, 4),
            "last_eval_delta": round(delta, 4),
            "last_eval_decision": "canary" if should_canary else "no_deploy",
            "last_eval_at": datetime.now(timezone.utc).isoformat()
        }, merge=True)
    except Exception as e:
        print(f"WARNING: Firestore eval record failed: {e}")

    if not should_canary:
        print(f"HANDLER: new model (F1={new_f1:.4f}) does not beat prod (F1={prod_f1:.4f}) by >={SM3_MIN_F1_DELTA} — stopping")
        return

    # ── Publish to canary_deploy ───────────────────────────
    try:
        next_payload = {
            **payload,
            "new_f1": round(new_f1, 4),
            "prod_f1": round(prod_f1, 4),
            "f1_delta": round(delta, 4)
        }
        publisher.publish(NEXT_TOPIC, json.dumps(next_payload).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return

    print(f"HANDLER: new model passes eval, proceeding to canary deployment")
