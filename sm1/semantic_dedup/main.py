import os, json, base64
from dotenv import load_dotenv
load_dotenv()

import functions_framework
from google.cloud import pubsub_v1, storage, aiplatform
from google.cloud import aiplatform_v1
import vertexai
from vertexai.language_models import TextEmbeddingModel

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "datascience-proj-gnanadeep-01")
REGION = os.environ.get("GOOGLE_CLOUD_LOCATION", "us-central1")
GCS_BUCKET = os.environ.get("GCS_BUCKET", f"{PROJECT_ID}-jd-embeddings")
# Deployed index ID on the endpoint (used for find_neighbors)
VECTOR_SEARCH_DEPLOYED_INDEX_ID = os.environ.get("DEPLOYED_INDEX_ID", "NOT_SET")
# Full endpoint resource name (used for querying)
VECTOR_SEARCH_ENDPOINT = os.environ.get("INDEX_ENDPOINT", "NOT_SET")
# Index numeric ID (used for upsert)
VECTOR_SEARCH_INDEX_ID = os.environ.get("VECTOR_SEARCH_INDEX_ID", "NOT_SET")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-extract-skills"
SIMILARITY_THRESHOLD = float(os.environ.get("SEMANTIC_DEDUP_THRESHOLD", "0.92"))

print(f"STARTUP: PROJECT_ID={PROJECT_ID} GCS_BUCKET={GCS_BUCKET}")
print(f"STARTUP: VECTOR_SEARCH_INDEX_ID={VECTOR_SEARCH_INDEX_ID}")
print(f"STARTUP: VECTOR_SEARCH_ENDPOINT={VECTOR_SEARCH_ENDPOINT}")

try:
    vertexai.init(project=PROJECT_ID, location=REGION)
    embed_model = TextEmbeddingModel.from_pretrained("text-embedding-004")
    print("STARTUP: Embedding model OK")
except Exception as e:
    print(f"STARTUP ERROR: Embedding model failed: {e}")
    embed_model = None

try:
    gcs = storage.Client(project=PROJECT_ID)
    bucket = gcs.bucket(GCS_BUCKET)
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

# Endpoint client — for find_neighbors (querying)
try:
    aiplatform.init(project=PROJECT_ID, location=REGION)
    vector_search_endpoint = aiplatform.MatchingEngineIndexEndpoint(VECTOR_SEARCH_ENDPOINT)
    print("STARTUP: Vector Search endpoint client OK")
except Exception as e:
    print(f"STARTUP ERROR: Vector Search endpoint init failed: {e}")
    vector_search_endpoint = None

# Index client — for upsert_datapoints (writing)
try:
    index_client = aiplatform_v1.IndexServiceClient(
        client_options={"api_endpoint": f"{REGION}-aiplatform.googleapis.com"}
    )
    INDEX_RESOURCE_NAME = f"projects/{PROJECT_ID}/locations/{REGION}/indexes/{VECTOR_SEARCH_INDEX_ID}"
    print("STARTUP: Vector Search index client OK")
except Exception as e:
    print(f"STARTUP ERROR: Vector Search index client init failed: {e}")
    index_client = None


@functions_framework.cloud_event
def semantic_dedup(cloud_event):
    """
    POSITION 5: Semantic Deduplication with Vertex AI Vector Search
    """
    print("HANDLER: invoked")

    try:
        pubsub_message = cloud_event.data["message"]
        
        if isinstance(pubsub_message["data"], bytes):
            raw = pubsub_message["data"].decode("utf-8")
        else:
            raw = base64.b64decode(pubsub_message["data"]).decode("utf-8")
        
        payload = json.loads(raw)
        print("HANDLER: payload decoded")
    except Exception as e:
        print(f"ERROR: decode failed: {e}")
        return

    file_name = payload.get("file", "unknown")
    doc_id = payload.get("doc_id", file_name)
    text = payload.get("jd_text_normalized", payload.get("jd_text_cleaned", payload.get("jd_text", "")))

    if not text:
        print(f"ERROR: empty text for {file_name}")
        return

    # Generate embedding
    try:
        embedding = embed_model.get_embeddings([text])[0].values
        print(f"HANDLER: embedding generated, dims={len(embedding)}")
    except Exception as e:
        print(f"ERROR: embedding generation failed: {e}")
        return

    # Query Vector Search for similar embeddings
    if vector_search_endpoint:
        try:
            print("DEBUG: Querying Vector Search...")
            response = vector_search_endpoint.find_neighbors(
                deployed_index_id=VECTOR_SEARCH_DEPLOYED_INDEX_ID,
                queries=[embedding],
                num_neighbors=5
            )

            if response and len(response) > 0:
                neighbors = response[0]
                for neighbor in neighbors:
                    distance = neighbor.distance
                    similarity = 1 - (distance / 2)  # Convert distance to similarity

                    if similarity >= SIMILARITY_THRESHOLD:
                        print(f"HANDLER: near-duplicate found, similarity={similarity:.4f}")
                        print(json.dumps({
                            "status": "near_duplicate",
                            "file": file_name,
                            "doc_id": doc_id,
                            "similarity": round(similarity, 4)
                        }))
                        return

            print("HANDLER: no near-duplicates found")
        except Exception as e:
            print(f"WARNING: Vector Search query failed: {e}")
    else:
        print("WARNING: Vector Search endpoint not initialized, skipping dedup check")

    # Unique JD - upsert embedding to Vector Search Index (not endpoint)
    if index_client:
        try:
            print("DEBUG: Storing embedding to Vector Search Index...")
            datapoint = aiplatform_v1.IndexDatapoint(
                datapoint_id=doc_id,
                feature_vector=list(embedding),
            )
            index_client.upsert_datapoints(
                request={"index": INDEX_RESOURCE_NAME, "datapoints": [datapoint]}
            )
            print("HANDLER: stored embedding in Vector Search Index")
        except Exception as e:
            print(f"WARNING: Vector Search upsert failed: {e} — retrying once...")
            try:
                index_client.upsert_datapoints(
                    request={"index": INDEX_RESOURCE_NAME, "datapoints": [datapoint]}
                )
                print("HANDLER: upsert succeeded on retry")
            except Exception as e2:
                print(f"ERROR: upsert retry also failed: {e2} — proceeding without storing embedding (dedup gap accepted)")
    else:
        print("WARNING: Vector Search index client not initialized, skipping upsert")

    # Also store metadata in GCS
    try:
        embedding_data = {
            "file": file_name,
            "doc_id": doc_id,
            "embedding_dims": len(embedding),
            "timestamp": str(__import__("datetime").datetime.utcnow()),
            "cached_skills": []
        }
        
        blob = bucket.blob(f"embeddings/{doc_id}.json")
        blob.upload_from_string(
            json.dumps(embedding_data),
            content_type="application/json"
        )
        print("HANDLER: stored metadata in GCS")
    except Exception as e:
        print(f"WARNING: GCS write failed: {e}")

    # Add embedding info to payload and publish
    payload["embedding_dims"] = len(embedding)

    # Publish to next step
    try:
        print("DEBUG: Publishing to extract-skills...")
        publisher.publish(NEXT_TOPIC, json.dumps(payload, default=str).encode("utf-8"))
        print(f"HANDLER: published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed: {e}")
        return

    print(json.dumps({
        "status": "unique",
        "file": file_name,
        "doc_id": doc_id,
        "embedding_dims": len(embedding)
    }))