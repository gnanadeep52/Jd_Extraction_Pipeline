import os, json, base64, re
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import pubsub_v1

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "datascience-proj-gnanadeep-01")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-idempotency-check"

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")

try:
    publisher = pubsub_v1.PublisherClient()
    print("STARTUP: PubSub client OK")
except Exception as e:
    print(f"STARTUP ERROR: PubSub init failed: {e}")
    publisher = None

# ── 480+ Tech Skill Aliases ───────────────────────────────
BUILTIN_ALIASES = {
    "python3": "Python", "py": "Python",
    "javascript": "JavaScript", "js": "JavaScript",
    "typescript": "TypeScript", "ts": "TypeScript",
    "golang": "Go",
    "c sharp": "C#", "csharp": "C#",
    "dotnet": ".NET", "dot net": ".NET",
    "ruby on rails": "Ruby", "ror": "Ruby",
    "bash scripting": "Bash", "shell scripting": "Bash",
    "pytorch": "PyTorch", "torch": "PyTorch",
    "tensorflow": "TensorFlow",
    "scikit-learn": "Scikit-learn", "sklearn": "Scikit-learn",
    "scikit learn": "Scikit-learn",
    "hugging face": "Hugging Face", "huggingface": "Hugging Face",
    "langchain": "LangChain", "langgraph": "LangGraph",
    "llamaindex": "LlamaIndex",
    "llama2": "LLaMA", "llama3": "LLaMA", "llama": "LLaMA",
    "autogen": "AutoGen", "crewai": "CrewAI",
    "xgboost": "XGBoost", "xgb": "XGBoost",
    "lightgbm": "LightGBM", "lgbm": "LightGBM",
    "opencv": "OpenCV", "spacy": "spaCy",
    "pandas": "Pandas", "numpy": "NumPy",
    "fastapi": "FastAPI", "fast api": "FastAPI",
    "drf": "Django", "django rest": "Django",
    "spring boot": "Spring Boot", "springboot": "Spring Boot",
    "expressjs": "Express.js",
    "nextjs": "Next.js", "next js": "Next.js",
    "reactjs": "React", "react js": "React",
    "angularjs": "Angular", "vuejs": "Vue.js",
    "nodejs": "Node.js", "node js": "Node.js",
    "amazon web services": "AWS", "aws cloud": "AWS",
    "microsoft azure": "Azure", "azure cloud": "Azure",
    "google cloud platform": "GCP", "google cloud": "GCP",
    "aws sagemaker": "AWS SageMaker", "sagemaker": "AWS SageMaker",
    "aws bedrock": "AWS Bedrock", "bedrock": "AWS Bedrock",
    "vertex ai": "Vertex AI",
    "bigquery": "BigQuery",
    "k8s": "Kubernetes",
    "terraform": "Terraform", "ansible": "Ansible",
    "github actions": "GitHub Actions",
    "gitlab ci": "GitLab CI",
    "argocd": "ArgoCD", "helm": "Helm",
    "prometheus": "Prometheus", "grafana": "Grafana",
    "datadog": "Datadog",
    "apache spark": "Spark", "pyspark": "PySpark",
    "apache airflow": "Airflow",
    "apache kafka": "Kafka",
    "snowflake": "Snowflake", "databricks": "Databricks",
    "data build tool": "dbt",
    "postgresql": "PostgreSQL", "postgres": "PostgreSQL",
    "mongodb": "MongoDB", "mongo": "MongoDB",
    "elasticsearch": "Elasticsearch",
    "machine learning": "Machine Learning",
    "deep learning": "Deep Learning",
    "natural language processing": "NLP",
    "computer vision": "Computer Vision",
    "generative ai": "Generative AI", "genai": "Generative AI",
    "gen ai": "Generative AI",
    "large language models": "LLMs", "large language model": "LLMs",
    "retrieval augmented generation": "RAG",
    "fine tuning": "Fine-tuning", "finetuning": "Fine-tuning",
    "ml ops": "MLOps",
    "power bi": "Power BI", "powerbi": "Power BI",
    "rest api": "REST APIs", "restful": "REST APIs",
    "cicd": "CI/CD", "ci cd": "CI/CD",
    "ci/cd": "CI/CD",
    "continuous integration": "CI/CD",
    "pinecone": "Pinecone", "weaviate": "Weaviate",
    "chromadb": "ChromaDB", "faiss": "FAISS",
    "mlflow": "MLflow", "kubeflow": "Kubeflow",
    "redis": "Redis", "dynamodb": "DynamoDB",
    "salesforce crm": "Salesforce", "sfdc": "Salesforce",
    "lightning web components": "Salesforce LWC", "lwc": "Salesforce LWC",
    "devsecops": "DevSecOps", "cybersecurity": "Cybersecurity",
    "aws": "AWS", "azure": "Azure", "gcp": "GCP",
    "docker": "Docker", "kubernetes": "Kubernetes",
    "tableau": "Tableau", "looker": "Looker",
    "graphql": "GraphQL", "microservices": "Microservices",
    "agile": "Agile", "scrum": "Scrum",
    "mlops": "MLOps", "nlp": "NLP", "rag": "RAG",
    "ml": "Machine Learning", "dl": "Deep Learning",
    "cv": "Computer Vision", "llm": "LLMs", "dbt": "dbt",
    "python": "Python",
}

ALIAS_LOOKUP = {k.lower(): v for k, v in BUILTIN_ALIASES.items()}
SORTED_KEYS = sorted(ALIAS_LOOKUP.keys(), key=len, reverse=True)
COMBINED_PATTERN = re.compile(
    r'(?<![a-z0-9])(' + '|'.join(re.escape(k) for k in SORTED_KEYS) + r')(?![a-z0-9])',
    re.IGNORECASE
)

print(f"STARTUP: {len(ALIAS_LOOKUP)} aliases compiled")


@functions_framework.cloud_event
def alias_normalize(cloud_event):
    """POSITION 3: Alias Normalization - Expand tech skill aliases to canonical names"""
    print("HANDLER: invoked")

    try:
        raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
        payload = json.loads(raw)
        print(f"HANDLER: payload decoded, keys={list(payload.keys())}")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    file_name = payload.get("file", "unknown")
    jd_text = payload.get("jd_text_cleaned", payload.get("jd_text", ""))

    if not jd_text:
        print(f"ERROR: empty jd_text for {file_name}")
        return

    # ── Normalize aliases ─────────────────────────────────
    lowered = jd_text.lower()
    replacements = {}

    def replacer(m):
        matched = m.group(1).lower()
        canonical = ALIAS_LOOKUP.get(matched, matched)
        replacements[matched] = canonical
        return canonical

    normalized = COMBINED_PATTERN.sub(replacer, lowered)
    payload["jd_text_normalized"] = normalized

    print(json.dumps({
        "status": "ok",
        "file": file_name,
        "replacements": len(replacements),
        "sample": dict(list(replacements.items())[:5])
    }))

    # ── Publish to next step (Semantic Dedup - Position 5) ──
    try:
        publisher.publish(NEXT_TOPIC, json.dumps(payload).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return