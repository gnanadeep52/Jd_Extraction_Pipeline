import os, json, base64, random
from datetime import datetime, timezone
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore, pubsub_v1, storage

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-sm3-finetune"
GCS_LABELED_BUCKET = os.environ.get("GCS_LABELED_BUCKET", f"{PROJECT_ID}-jd-labeled")
SM3_EVAL_BUCKET = os.environ.get("SM3_EVAL_BUCKET", f"{PROJECT_ID}-jd-eval")
SM3_SAMPLE_SIZE = int(os.environ.get("SM3_SAMPLE_SIZE", "3000"))
SM3_EVAL_SIZE_HIGH = int(os.environ.get("SM3_EVAL_SIZE_HIGH", "40"))
SM3_EVAL_SIZE_LOW = int(os.environ.get("SM3_EVAL_SIZE_LOW", "10"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")
print(f"STARTUP: GCS_LABELED_BUCKET={GCS_LABELED_BUCKET}")
print(f"STARTUP: SM3_EVAL_BUCKET={SM3_EVAL_BUCKET}")
print(f"STARTUP: SM3_SAMPLE_SIZE={SM3_SAMPLE_SIZE}")
print(f"STARTUP: SM3_EVAL_SIZE_HIGH={SM3_EVAL_SIZE_HIGH}, SM3_EVAL_SIZE_LOW={SM3_EVAL_SIZE_LOW}")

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


def _build_sft_example(jd_text, skills):
    """
    Formats one labeled example as Gemini SFT JSONL row.
    Input: JD text. Output: JSON with technical_skills only.
    """
    prompt = f"""You are an expert technical recruiter and skill extraction engine.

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

    response = json.dumps({
        "technical_skills": skills
    })

    return {
        "contents": [
            {"role": "user", "parts": [{"text": prompt}]},
            {"role": "model", "parts": [{"text": response}]}
        ]
    }


def _reservoir_sample(stream, k):
    """
    Reservoir sampling: selects k items from a Firestore stream
    without loading all docs into memory at once.
    """
    reservoir = []
    for i, item in enumerate(stream):
        if i < k:
            reservoir.append(item)
        else:
            j = random.randint(0, i)
            if j < k:
                reservoir[j] = item
    return reservoir


def _eval_bucket_has_files():
    """Returns True if the GCS eval bucket already has eval JSON files."""
    try:
        bucket = gcs.bucket(SM3_EVAL_BUCKET)
        blobs = list(bucket.list_blobs(max_results=1))
        return len(blobs) > 0
    except Exception as e:
        print(f"WARNING: could not check eval bucket: {e}")
        return False


def _setup_eval_set(all_docs):
    """
    First-run only: picks eval docs from all_docs, marks them in Firestore,
    uploads to GCS eval bucket.

    Selection:
      - Top SM3_EVAL_SIZE_HIGH (40) by confidence  -> reliable ground truth
      - Bottom SM3_EVAL_SIZE_LOW (10) by confidence -> harder JDs for coverage

    Returns set of doc_ids marked as eval (to exclude from training).
    """
    print(f"HANDLER: setting up eval set for the first time...")

    # Filter docs that have both jd_text and skills
    valid = []
    for doc in all_docs:
        data = doc.to_dict()
        if data.get("jd_text") and data.get("skills"):
            valid.append((doc, data))

    if len(valid) < SM3_EVAL_SIZE_HIGH + SM3_EVAL_SIZE_LOW:
        print(f"WARNING: not enough valid docs ({len(valid)}) to build full eval set — using all available")

    # Sort by confidence descending
    valid.sort(key=lambda x: float(x[1].get("confidence", 0.0)), reverse=True)

    # Pick top 40 (high confidence) + bottom 10 (low confidence)
    high_conf = valid[:SM3_EVAL_SIZE_HIGH]
    low_conf = valid[-SM3_EVAL_SIZE_LOW:] if len(valid) > SM3_EVAL_SIZE_HIGH else []
    eval_docs = high_conf + low_conf

    # Deduplicate (in case list is short and they overlap)
    seen_ids = set()
    deduped = []
    for doc, data in eval_docs:
        if doc.id not in seen_ids:
            seen_ids.add(doc.id)
            deduped.append((doc, data))
    eval_docs = deduped

    print(f"HANDLER: selected {len(eval_docs)} eval docs "
          f"({len(high_conf)} high-conf + {len(low_conf)} low-conf)")

    # Mark each as eval_set=True in Firestore + upload to GCS eval bucket
    eval_bucket = gcs.bucket(SM3_EVAL_BUCKET)
    marked_ids = set()

    for doc, data in eval_docs:
        doc_id = doc.id
        try:
            db.collection("jd_labeled").document(doc_id).update({"eval_set": True})
        except Exception as e:
            print(f"WARNING: Firestore mark failed for {doc_id}: {e}")
            continue

        try:
            blob = eval_bucket.blob(f"{doc_id}.json")
            blob.upload_from_string(
                json.dumps({
                    "jd_text": data["jd_text"],
                    "skills": data["skills"]
                }),
                content_type="application/json"
            )
        except Exception as e:
            print(f"WARNING: GCS eval upload failed for {doc_id}: {e}")
            # Revert Firestore mark so it doesn't get excluded from training silently
            try:
                db.collection("jd_labeled").document(doc_id).update({"eval_set": False})
            except Exception:
                pass
            continue

        marked_ids.add(doc_id)

    print(f"HANDLER: eval set ready — {len(marked_ids)} docs marked and uploaded")
    return marked_ids


@functions_framework.cloud_event
def data_prep(cloud_event):
    """
    SM3 POSITION 3: Data Prep
    - On first run: auto-selects eval set (40 high-conf + 10 low-conf) from jd_labeled,
      marks eval_set=True in Firestore, uploads to GCS SM3_EVAL_BUCKET
    - All runs: filters out eval docs, reservoir-samples remaining for training
    - Formats each as Gemini SFT JSONL
    - Uploads train.jsonl + validation.jsonl (90/10 split) to GCS
    - Publishes GCS paths to jd-sm3-finetune
    """
    print("HANDLER: invoked")

    try:
        raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
        payload = json.loads(raw)
        print(f"HANDLER: payload: {payload}")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    # ── Load all jd_labeled docs ───────────────────────────
    try:
        print("HANDLER: loading all docs from jd_labeled...")
        all_docs = list(db.collection("jd_labeled").stream())
        print(f"HANDLER: total docs in jd_labeled: {len(all_docs)}")
    except Exception as e:
        print(f"ERROR: Firestore load failed: {e}")
        return

    # ── Setup eval set on first run ────────────────────────
    eval_ids = set()
    if not _eval_bucket_has_files():
        eval_ids = _setup_eval_set(all_docs)
    else:
        # Collect already-marked eval doc IDs from loaded docs
        for doc in all_docs:
            if doc.to_dict().get("eval_set", False):
                eval_ids.add(doc.id)
        print(f"HANDLER: eval set already exists — {len(eval_ids)} eval docs will be excluded")

    # ── Filter out eval docs for training ─────────────────
    train_docs = [doc for doc in all_docs if doc.id not in eval_ids]
    print(f"HANDLER: {len(train_docs)} docs available for training after excluding eval set")

    # ── Reservoir sample from training docs ───────────────
    if len(train_docs) > SM3_SAMPLE_SIZE:
        sampled = _reservoir_sample(iter(train_docs), SM3_SAMPLE_SIZE)
    else:
        sampled = train_docs
    print(f"HANDLER: sampled {len(sampled)} docs for training")

    if len(sampled) < 10:
        print(f"ERROR: too few labeled docs ({len(sampled)}) to prep training data")
        return

    # ── Build SFT JSONL examples ───────────────────────────
    examples = []
    skipped = 0
    for doc in sampled:
        data = doc.to_dict()
        jd_text = data.get("jd_text", "")
        skills = data.get("skills", [])

        if not jd_text or not skills:
            skipped += 1
            continue

        examples.append(_build_sft_example(jd_text, skills))

    print(f"HANDLER: built {len(examples)} examples, skipped {skipped}")

    if len(examples) < 10:
        print(f"ERROR: too few valid examples ({len(examples)}) after filtering")
        return

    # ── 90/10 train/validation split ──────────────────────
    random.shuffle(examples)
    split_idx = int(len(examples) * 0.9)
    train_examples = examples[:split_idx]
    val_examples = examples[split_idx:]
    print(f"HANDLER: train={len(train_examples)}, validation={len(val_examples)}")

    # ── Upload to GCS ──────────────────────────────────────
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    train_path = f"sm3/training/{run_id}/train.jsonl"
    val_path = f"sm3/training/{run_id}/validation.jsonl"

    try:
        bucket = gcs.bucket(GCS_LABELED_BUCKET)

        train_blob = bucket.blob(train_path)
        train_blob.upload_from_string(
            "\n".join(json.dumps(ex) for ex in train_examples),
            content_type="application/jsonl"
        )
        print(f"HANDLER: train.jsonl uploaded -> gs://{GCS_LABELED_BUCKET}/{train_path}")

        val_blob = bucket.blob(val_path)
        val_blob.upload_from_string(
            "\n".join(json.dumps(ex) for ex in val_examples),
            content_type="application/jsonl"
        )
        print(f"HANDLER: validation.jsonl uploaded -> gs://{GCS_LABELED_BUCKET}/{val_path}")
    except Exception as e:
        print(f"ERROR: GCS upload failed: {e}")
        return

    # ── Publish to finetune_job ────────────────────────────
    try:
        next_payload = {
            **payload,
            "run_id": run_id,
            "train_gcs_uri": f"gs://{GCS_LABELED_BUCKET}/{train_path}",
            "val_gcs_uri": f"gs://{GCS_LABELED_BUCKET}/{val_path}",
            "train_count": len(train_examples),
            "val_count": len(val_examples)
        }
        publisher.publish(NEXT_TOPIC, json.dumps(next_payload).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return

    print(json.dumps({
        "status": "data_prep_complete",
        "run_id": run_id,
        "eval_docs": len(eval_ids),
        "train_count": len(train_examples),
        "val_count": len(val_examples),
        "train_gcs": f"gs://{GCS_LABELED_BUCKET}/{train_path}",
        "next": "finetune_job"
    }))
