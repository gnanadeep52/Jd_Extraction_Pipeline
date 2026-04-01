import os
import json
import base64
import re
from dotenv import load_dotenv

load_dotenv()

import functions_framework
from google.cloud import pubsub_v1

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
NEXT_TOPIC = f"projects/{PROJECT_ID}/topics/jd-quality-gate"

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")

try:
    publisher = pubsub_v1.PublisherClient()
    print("STARTUP: PubSub client OK")
except Exception as e:
    print(f"STARTUP ERROR: PubSub init failed: {e}")
    publisher = None


def clean_text(text: str) -> str:
    """Clean and normalize text"""
    text = re.sub(r'http\S+', '', text)
    text = re.sub(r'<[^>]+>', '', text)
    # Preserve tech chars: + (C++), . (Node.js), # (C#), @ (decorators), () [] for context
    text = re.sub(r'[^\w\s,./#+\-@()[\]]', ' ', text)
    text = re.sub(r'\s+', ' ', text).strip()
    return text


@functions_framework.cloud_event
def preprocess(cloud_event):
    """POSITION 1: Preprocessing - Clean text only"""
    print("HANDLER: invoked")

    try:
        pubsub_message = cloud_event.data["message"]
        message_data = pubsub_message["data"]
        
        print(f"DEBUG: message_data type={type(message_data)}")
        print(f"DEBUG: message_data length={len(message_data) if message_data else 0}")
        
        if not message_data:
            print("ERROR: message_data is empty")
            return
        
        # Decode base64
        decoded_bytes = base64.b64decode(message_data)
        print(f"DEBUG: decoded_bytes length={len(decoded_bytes)}")
        
        raw = decoded_bytes.decode("utf-8")
        print(f"DEBUG: raw={raw[:100]}")
        
        payload = json.loads(raw)
        print(f"SUCCESS: decoded payload with keys={list(payload.keys())}")
        
    except Exception as e:
        print(f"ERROR: Failed to decode - {e}")
        import traceback
        traceback.print_exc()
        return

    file_name = payload.get("file", "unknown")
    jd_text = payload.get("jd_text", "")

    if not jd_text:
        print(f"ERROR: empty jd_text for {file_name}")
        return

    # Clean text
    cleaned = clean_text(jd_text)
    payload["jd_text_cleaned"] = cleaned
    
    print(json.dumps({
        "status": "cleaned",
        "file": file_name,
        "original_length": len(jd_text),
        "cleaned_length": len(cleaned),
    }))

    # Publish to next topic
    try:
        publisher.publish(NEXT_TOPIC, json.dumps(payload).encode("utf-8"))
        print(f"Published to {NEXT_TOPIC}")
    except Exception as e:
        print(f"ERROR: publish failed - {e}")