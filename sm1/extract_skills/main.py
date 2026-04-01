import os
import json
import base64
from dotenv import load_dotenv

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
import vertexai
from vertexai.generative_models import GenerativeModel
from google.cloud import pubsub_v1

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-conf-score-validate"

FINETUNED_MODEL_PROJECT = os.environ.get("FINETUNED_MODEL_PROJECT", PROJECT_ID)
FINETUNED_MODEL_ENDPOINT = os.environ.get("FINETUNED_MODEL_ENDPOINT", "NOT_SET")
FINETUNED_MODEL_REGION = os.environ.get("FINETUNED_MODEL_REGION", REGION)

print(f"STARTUP: PROJECT_ID={PROJECT_ID} REGION={REGION}")
print(f"STARTUP: FINETUNED_MODEL_PROJECT={FINETUNED_MODEL_PROJECT}")
print(f"STARTUP: FINETUNED_MODEL_ENDPOINT={FINETUNED_MODEL_ENDPOINT}")

if not FINETUNED_MODEL_ENDPOINT or FINETUNED_MODEL_ENDPOINT == "NOT_SET":
    raise ValueError("FINETUNED_MODEL_ENDPOINT env var not set")

try:
    vertexai.init(project=FINETUNED_MODEL_PROJECT, location=FINETUNED_MODEL_REGION)
    gemini = GenerativeModel(FINETUNED_MODEL_ENDPOINT)
    print("STARTUP: Gemini endpoint loaded OK")
except Exception as e:
    print(f"STARTUP ERROR: Endpoint init failed: {e}")
    gemini = None

try:
    publisher = pubsub_v1.PublisherClient()
    print("STARTUP: PubSub client OK")
except Exception as e:
    print(f"STARTUP ERROR: PubSub init failed: {e}")
    publisher = None


def build_prompt(jd_text: str) -> str:
    """Build extraction prompt"""
    return f"""You are an expert technical recruiter and skill extraction engine.

Extract ALL technical skills from the job description below.

What to include:
- Programming languages → Python, Java, Go, TypeScript
- Frameworks → FastAPI, React, Spring Boot, PyTorch
- Cloud services → AWS, Vertex AI, Azure OpenAI, BigQuery
- Databases → PostgreSQL, MongoDB, Redis, Elasticsearch
- DevOps tools → Docker, Kubernetes, Terraform, GitHub Actions
- AI/ML → LLMs, RAG, Fine-tuning, Embeddings, MLOps
- Engineering methods → CI/CD, Agile, TDD, Microservices

Rules:
- Extract ONLY technical skills (no soft skills)
- Extract ONLY from the JD (no assumptions)
- Use canonical names
- 1-4 words per skill
- Return ONLY valid JSON

Return format:
{{
  "technical_skills": ["Python", "FastAPI", "PostgreSQL"],
  "confidence": 0.93
}}

Job Description:
{jd_text}"""


@functions_framework.cloud_event
def extract_skills(cloud_event):
    """POSITION 6: Extract Technical Skills using fine-tuned model"""
    print("HANDLER: invoked")

    try:
        raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
        payload = json.loads(raw)
        print(f"HANDLER: payload decoded, keys={list(payload.keys())}")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    file_name = payload.get("file", "unknown")
    jd_text = payload.get("jd_text_normalized", payload.get("jd_text_cleaned", payload.get("jd_text", "")))

    if not jd_text:
        print(f"ERROR: empty jd_text for {file_name}")
        return

    if gemini is None:
        print("ERROR: Gemini endpoint not initialized")
        return

    # ── Call fine-tuned model ─────────────────────────────
    try:
        prompt = build_prompt(jd_text)
        response = gemini.generate_content(
            prompt,
            generation_config={
                "temperature": 0.2,
                "max_output_tokens": 2048,
                "top_p": 0.8,
            }
        )

        raw_text = response.text.strip()
        print(f"HANDLER: raw model response: {raw_text[:500]}")
        print("HANDLER: model response received")

        # ── Parse JSON response ────────────────────────────
        # Strip markdown fences
        if "```json" in raw_text:
            raw_text = raw_text.split("```json")[1].split("```")[0].strip()
        elif "```" in raw_text:
            parts = raw_text.split("```")
            raw_text = parts[1].strip()
            if raw_text.startswith("json"):
                raw_text = raw_text[4:].strip()

        # Extract JSON object
        start = raw_text.find("{")
        end = raw_text.rfind("}") + 1
        if start != -1 and end > start:
            raw_text = raw_text[start:end]

        result = json.loads(raw_text)

        # Validate response
        if "technical_skills" not in result or "confidence" not in result:
            raise ValueError("Missing required fields in model response")

        skills = result.get("technical_skills", [])
        confidence = result.get("confidence", 0.0)

        if not skills or len(skills) == 0:
            print(f"WARNING: No skills extracted for {file_name}")

        print(json.dumps({
            "status": "ok",
            "file": file_name,
            "skills_count": len(skills),
            "confidence": round(confidence, 4)
        }))

    except Exception as e:
        print(f"ERROR: skill extraction failed: {e}")
        return

    # ── Publish to next step (Confidence Score & Validation) ──
    try:
        payload["skills"] = skills
        payload["confidence"] = confidence
        publisher.publish(NEXT_TOPIC, json.dumps(payload).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return