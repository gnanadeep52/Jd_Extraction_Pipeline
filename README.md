# JD Skill Extraction Pipeline

A fully automated system that reads a job description (JD), extracts the technical skills from it using AI, and gets smarter over time by learning from human feedback.

---

## What Does It Do?

You give it a job description. It gives you back a clean list of technical skills.

**Input:**
```json
{
  "jd_text": "We need a Senior Engineer with Python, FastAPI, Docker, Kubernetes, AWS..."
}
```

**Output:**
```json
{
  "technical_skills": ["Python", "FastAPI", "Docker", "Kubernetes", "AWS"],
  "confidence": 0.94
}
```

See [examples/input_example.json](examples/input_example.json) and [examples/output_example.json](examples/output_example.json) for a full example.

---

## How It Works — The Big Picture

The pipeline has 3 stages, each one building on the previous:

```
You send a JD
      ↓
SM1 — Clean it, check for duplicates, extract skills with AI
      ↓
      ├── High confidence (≥ 0.85) → Done! Return skills to user
      └── Low confidence (< 0.85)  → SM2: Ask a human to review
                                          ↓
                                    SM2 — Human approves / edits / rejects
                                          ↓
                                    SM3 — When enough reviews collected,
                                          retrain the AI model automatically
```

---

## Full Pipeline Diagram

```mermaid
flowchart TD
    subgraph SM1["SM1 — Ingestion & Extraction"]
        A([JD Text Input]) --> B[Preprocess\nClean text]
        B --> C{Quality Gate}
        C -->|Too short / no content| REJ1[Rejected to GCS]
        C -->|Pass| D[Alias Normalize\nk8s → Kubernetes]
        D --> E{Idempotency Check\nMD5 hash}
        E -->|Exact duplicate| DROP1[Dropped]
        E -->|New| F{Semantic Dedup\nVector Search}
        F -->|Similarity ≥ 0.92| DROP2[Dropped near-duplicate]
        F -->|Unique| G[Extract Skills\nGemini 2.5 Flash]
        G --> H{Confidence Score}
        H -->|≥ 0.85 High| DONE([Skills returned to user])
        H -->|< 0.85 Low| SM2_IN
    end

    subgraph SM2["SM2 — Human Review"]
        SM2_IN([Low confidence JD]) --> I[HITL Subscriber\nSlack notification sent]
        I --> J{Reviewer action\nwithin 24h}
        J -->|Approve / Edit| K[Save to jd_labeled\nCounter ++]
        J -->|Reject| REJ2[Rejected to GCS]
        J -->|No action 24h| EXP[Expired to GCS]
        K --> L{Counter ≥ 500?}
        L -->|No| WAIT[Wait for more reviews]
        L -->|Yes| SM3_IN
    end

    subgraph SM3["SM3 — Auto Retraining"]
        SM3_IN([Retrain triggered]) --> M[Trigger Validator\nConfirm ≥ 500 reviews]
        M --> N[Drift Detector\nKL divergence check]
        N -->|No drift and < 90 days| SKIP[Skip retrain]
        N -->|Drift detected or ≥ 90 days| O[Data Prep\n450 train + 50 eval docs]
        O --> P[Finetune Job\nVertex AI SFT\nPolled every 5 min]
        P --> Q[Evaluator\nNew F1 vs Prod F1\non 50 fixed eval docs]
        Q -->|Not better by 2%| NODEP[No deployment\nKeep current model]
        Q -->|Better by ≥ 2%| R[Canary Deploy\n10% traffic for 48h]
        R --> S{Rollout Decider\nAfter 48h}
        S -->|Holding up| ROLL([Full Rollout 100%\nSlack: rollout complete])
        S -->|Underperforming| BACK([Rollback to prod\nSlack: rollback])
    end
```

---

## Stage 1 — SM1: Ingestion & Skill Extraction

SM1 is a chain of 7 steps. Each step does one job and passes the result to the next.

### Step 1: Preprocess
Cleans up the raw JD text.
- Removes HTML tags, URLs, and extra whitespace
- Preserves tech characters like `C++`, `Node.js`, `C#`

### Step 2: Quality Gate
Checks if the JD is actually useful.
- Rejects if the text is too short or has no real content
- Rejected JDs go to GCS (cold storage) and the pipeline stops here for them

### Step 3: Alias Normalize
Standardizes tech names so the AI gets consistent input.
- `k8s` → `Kubernetes`
- `Postgres` → `PostgreSQL`
- `tf` → `TensorFlow`
- 480+ aliases covered

### Step 4: Idempotency Check
Prevents the exact same JD from being processed twice.
- Creates an MD5 hash of the normalized text
- Checks Firestore — if hash already exists, drop it (exact duplicate)

### Step 5: Semantic Dedup
Catches near-duplicate JDs (same job, slightly reworded).
- Converts the JD into a vector embedding using `text-embedding-004`
- Searches Vertex AI Vector Search for similar JDs
- If similarity ≥ 0.92 → near-duplicate, drop it
- If new → store the embedding for future comparisons
- If Vector Search fails → retries once, then continues anyway (user gets results fast)

### Step 6: Extract Skills
The main AI step — extracts technical skills from the JD.
- Sends the JD to a fine-tuned **Gemini 2.5 Flash** model
- Gets back a list of skills + a confidence score (0.0 to 1.0)

### Step 7: Confidence Router
Decides what to do based on how confident the AI is.
- **Confidence ≥ 0.85** → AI is sure → save to Firestore, return skills to user
- **Confidence < 0.85** → AI is unsure → send to SM2 for human review

---

## Stage 2 — SM2: Human Review

When the AI isn't confident enough, a human reviewer steps in.

### What happens:
1. **Slack notification sent** — reviewer sees the JD + AI-extracted skills with three buttons: Approve / Edit / Reject
2. **Review form available** — reviewer can also open a web form to edit the skills list
3. **24-hour timeout** — if no action is taken, the review automatically expires

### Reviewer actions:
| Action | What happens |
|--------|-------------|
| **Approve** | Skills are saved as-is to the labeled training dataset |
| **Edit** | Reviewer corrects the skills list, saved to training dataset |
| **Reject** | JD is discarded (bad quality or irrelevant) |
| **Timeout (24h)** | Automatically marked as expired |

Every approval/edit increments a counter. When **500 reviews** are collected, SM3 kicks in automatically.

---

## Stage 3 — SM3: Automatic Model Retraining

SM3 makes the AI smarter over time by retraining it on human-approved data.

### When does it trigger?
Two ways:
- **Real-time**: Every time a human approves/edits in SM2 — when the count hits 500, SM3 starts immediately
- **Daily schedule**: Cloud Scheduler checks every day — if 500+ reviews AND the skill distribution has changed significantly (or it's been 90+ days), SM3 starts

### What SM3 does (7 steps):

**Step 1 — Trigger Validator**: Confirms there's enough labeled data (≥ 500 reviews) before doing anything expensive.

**Step 2 — Drift Detector**: Checks if the new JDs are actually different from what the model was trained on.
- Compares skill frequencies between old data and new data using KL divergence
- If skills have shifted significantly → retrain
- If it's been ≥ 90 days since last retrain → retrain anyway (safety net)

**Step 3 — Data Prep**: Prepares the training data.
- On first run: picks the **top 40 highest-confidence** + **10 lowest-confidence** reviews as a fixed eval set (stored in GCS, never used for training)
- All other reviews → formatted as training examples (JD text → skills list)
- Splits into 90% train / 10% validation
- Uploads to GCS as JSONL files

**Step 4 — Finetune Job**: Submits a fine-tuning job to Vertex AI.
- Trains Gemini 2.5 Flash on the labeled data
- Fine-tuning takes 1-3 hours — uses Cloud Tasks to poll every 5 minutes (Cloud Functions can't wait that long)
- When done → passes the new model to the evaluator

**Step 5 — Evaluator**: Checks if the new model is actually better than the current production model.
- Runs both models on the fixed 50-doc eval set
- Computes F1 score (how well predicted skills match ground truth)
- New model must beat prod by **≥ 2% F1** to proceed
- If it doesn't → stop here, keep current model

**Step 6 — Canary Deploy**: Safely rolls out the new model.
- Deploys new model at **10% traffic**, keeps old model at 90%
- Waits **48 hours** (via Cloud Tasks) to observe real production behavior

**Step 7 — Rollout Decider**: After 48 hours, makes the final call.
- New model holding up → **full rollout** (100% traffic), old model removed, counter reset to 0
- New model underperforming → **rollback**, old model restored to 100%
- Sends a Slack notification with the outcome either way

---

## Project Structure

```
jd_extraction_pipeline/
│
├── sm1/                        # Stage 1: Ingestion & Extraction
│   ├── preprocess/             # Clean JD text
│   ├── quality_gate/           # Validate JD quality
│   ├── alias_normalize/        # Standardize tech names
│   ├── idempotency_check/      # Exact duplicate detection
│   ├── semantic_dedup/         # Near-duplicate detection (Vector Search)
│   ├── extract_skills/         # AI skill extraction (Gemini)
│   └── conf_score_validator/   # Route by confidence score
│
├── sm2/                        # Stage 2: Human Review
│   ├── hitl_subscriber/        # Send Slack notification + timeout
│   ├── review_form/            # Web form for editing skills
│   └── review_callback/        # Handle approve / edit / reject
│
├── sm3/                        # Stage 3: Auto Retraining
│   ├── trigger_validator/      # Check if enough data to retrain
│   ├── drift_detector/         # Check if skills have drifted
│   ├── data_prep/              # Build training JSONL + eval set
│   ├── finetune_job/           # Submit + poll Vertex AI SFT job
│   ├── evaluator/              # Compare new model vs prod (F1)
│   ├── canary_deploy/          # Deploy at 10% traffic for 48h
│   └── rollout_decider/        # Full rollout or rollback
│
├── examples/
│   ├── input_example.json      # What a user sends in
│   └── output_example.json     # What the pipeline returns
│
├── test_sm1.py                 # Tests for SM1 (semantic dedup retry)
├── test_sm2.py                 # Tests for SM2 (approve/edit/reject/timeout)
├── test_sm3.py                 # Tests for SM3 (trigger/drift/data_prep/rollout)
└── .env                        # Environment variables (never commit this)
```

---

## GCP Resources

| Resource | Value |
|----------|-------|
| Project | `datascience-proj-gnanadeep-01` |
| Region | `us-central1` |
| Embedding Model | `text-embedding-004` |
| Skill Extraction Model | Gemini 2.5 Flash (fine-tuned) |
| Vector Search Index | `8383690399885033472` (STREAM_UPDATE) |
| Vector Search Endpoint | `8598614136789663744` |
| Fine-tuned Model Endpoint | `5453314340734107648` |

---

## Firestore Collections

| Collection | What's stored |
|------------|--------------|
| `jd_idempotency` | MD5 hashes of all processed JDs (exact dedup) |
| `jd_reviews` | Pending / approved / rejected / expired human reviews |
| `jd_labeled` | All human-approved skill extractions (SM3 training data) |
| `jd_counters/sm3_stats` | Counter of approvals since last retrain + canary state |

---

## Running Tests

```bash
# SM1 — semantic dedup retry logic (no GCP needed, fully mocked)
python test_sm1.py

# SM2 — human review flow (requires real Firestore + GCS)
python test_sm2.py

# SM3 — retrain pipeline (requires real Firestore + GCS, Vertex AI mocked)
python test_sm3.py
```

---

## Important Design Decisions

**Why two dedup layers?**
Exact dedup is fast and free (MD5 hash). Semantic dedup catches reworded versions of the same job that have different hashes. Both are needed.

**Why does SM3 wait for 500 reviews before retraining?**
Fine-tuning Gemini on fewer than ~450 examples produces almost no improvement over the base model. 500 reviews gives 450 for training and 50 for evaluation — the minimum for meaningful results.

**Why use Cloud Tasks for polling in SM3?**
Vertex AI fine-tuning takes 1-3 hours. Cloud Functions time out after 60 minutes. Cloud Tasks lets us schedule a callback every 5 minutes to check job status, effectively extending the wait indefinitely.

**Why canary deploy instead of direct rollout?**
10% canary for 48 hours means if the new model is bad, only 10% of users are affected before we roll back. It's a safety net between evaluation (lab results) and real production traffic.

**Why is the eval set fixed (not reshuffled each retrain)?**
If the eval set changes each time, F1 scores between retrain cycles are not comparable. A fixed eval set means "this model scores X on these 50 JDs" is a consistent benchmark across all future retrains.
