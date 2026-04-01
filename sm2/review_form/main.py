# sm2/review_form/main.py
import os, json
from dotenv import load_dotenv
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '..', '.env'))

import functions_framework
from google.cloud import firestore

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT", "NOT_SET")
CALLBACK_BASE_URL = os.environ.get("CALLBACK_BASE_URL", "")

print(f"STARTUP: PROJECT_ID={PROJECT_ID}")

try:
    db = firestore.Client(project=PROJECT_ID, database="(default)")
    print("STARTUP: Firestore client OK")
except Exception as e:
    print(f"STARTUP ERROR: Firestore failed: {e}")
    db = None


@functions_framework.http
def review_form(request):
    print("HANDLER: invoked")

    doc_id = request.args.get("doc_id")
    if not doc_id:
        return ("Missing doc_id", 400)

    # ── Get review record from Firestore ──────────────────
    try:
        doc = db.collection("jd_reviews").document(doc_id).get()
        if not doc.exists:
            return ("Review not found", 404)
        review = doc.to_dict()
    except Exception as e:
        print(f"ERROR: Firestore get failed: {e}")
        return ("Error fetching review", 500)

    skills     = review.get("skills", [])
    job_title  = review.get("job_title", "Unknown")
    confidence = review.get("confidence", 0)
    file_name  = review.get("file", "unknown")
    status     = review.get("status", "pending")
    jd_text    = review.get("jd_text", "")

    # ── Render HTML form ──────────────────────────────────
    skills_tags = "\n".join([
        f'''<div class="skill-tag" id="skill-{i}">
            {skill}
            <span class="remove-btn" onclick="removeSkill({i})">×</span>
        </div>'''
        for i, skill in enumerate(skills)
    ])

    skills_json = json.dumps(skills)

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Review JD — {file_name}</title>
    <style>
        * {{ box-sizing: border-box; margin: 0; padding: 0; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
            background: #f0f2f5;
            min-height: 100vh;
            display: flex;
            align-items: center;
            justify-content: center;
            padding: 20px;
        }}
        .container {{
            background: white;
            border-radius: 12px;
            padding: 32px;
            max-width: 700px;
            width: 100%;
            box-shadow: 0 4px 24px rgba(0,0,0,0.1);
        }}
        .header {{
            display: flex;
            align-items: center;
            gap: 12px;
            margin-bottom: 24px;
            padding-bottom: 20px;
            border-bottom: 2px solid #f0f2f5;
        }}
        .header-icon {{
            width: 48px;
            height: 48px;
            background: #4F46E5;
            border-radius: 10px;
            display: flex;
            align-items: center;
            justify-content: center;
            font-size: 24px;
        }}
        h1 {{ font-size: 20px; color: #1a1a2e; }}
        .subtitle {{ color: #6b7280; font-size: 14px; margin-top: 2px; }}
        .meta-grid {{
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 12px;
            margin-bottom: 24px;
        }}
        .meta-item {{
            background: #f8fafc;
            border-radius: 8px;
            padding: 12px 16px;
        }}
        .meta-label {{
            font-size: 11px;
            color: #9ca3af;
            text-transform: uppercase;
            letter-spacing: 0.5px;
            margin-bottom: 4px;
        }}
        .meta-value {{
            font-size: 14px;
            color: #1a1a2e;
            font-weight: 600;
        }}
        .confidence-bar {{
            height: 4px;
            background: #e5e7eb;
            border-radius: 2px;
            margin-top: 6px;
        }}
        .confidence-fill {{
            height: 100%;
            background: {'#10b981' if confidence >= 0.85 else '#f59e0b'};
            border-radius: 2px;
            width: {confidence * 100:.0f}%;
        }}
        .section-title {{
            font-size: 14px;
            font-weight: 600;
            color: #374151;
            margin-bottom: 12px;
            display: flex;
            align-items: center;
            justify-content: space-between;
        }}
        .skill-count {{
            font-size: 12px;
            color: #9ca3af;
            font-weight: normal;
        }}
        .skills-container {{
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
            min-height: 60px;
            padding: 12px;
            background: #f8fafc;
            border-radius: 8px;
            border: 2px dashed #e5e7eb;
            margin-bottom: 16px;
        }}
        .skill-tag {{
            background: #ede9fe;
            color: #5b21b6;
            padding: 6px 10px;
            border-radius: 20px;
            font-size: 13px;
            font-weight: 500;
            display: flex;
            align-items: center;
            gap: 6px;
        }}
        .remove-btn {{
            cursor: pointer;
            color: #7c3aed;
            font-size: 16px;
            line-height: 1;
            opacity: 0.7;
        }}
        .remove-btn:hover {{ opacity: 1; }}
        .add-skill-row {{
            display: flex;
            gap: 8px;
            margin-bottom: 24px;
        }}
        .add-input {{
            flex: 1;
            padding: 10px 14px;
            border: 2px solid #e5e7eb;
            border-radius: 8px;
            font-size: 14px;
            outline: none;
            transition: border-color 0.2s;
        }}
        .add-input:focus {{ border-color: #4F46E5; }}
        .add-btn {{
            padding: 10px 18px;
            background: #4F46E5;
            color: white;
            border: none;
            border-radius: 8px;
            font-size: 14px;
            font-weight: 600;
            cursor: pointer;
        }}
        .add-btn:hover {{ background: #4338ca; }}
        .status-badge {{
            display: inline-block;
            padding: 3px 10px;
            border-radius: 20px;
            font-size: 12px;
            font-weight: 600;
            background: {'#fef3c7' if status == 'pending' else '#d1fae5'};
            color: {'#d97706' if status == 'pending' else '#065f46'};
            margin-bottom: 20px;
        }}
        .action-row {{
            display: flex;
            gap: 12px;
            margin-top: 8px;
        }}
        .btn {{
            flex: 1;
            padding: 12px;
            border: none;
            border-radius: 8px;
            font-size: 15px;
            font-weight: 600;
            cursor: pointer;
            transition: opacity 0.2s;
        }}
        .btn:hover {{ opacity: 0.9; }}
        .btn-approve {{
            background: #10b981;
            color: white;
        }}
        .btn-edit {{
            background: #4F46E5;
            color: white;
        }}
        .btn-reject {{
            background: #ef4444;
            color: white;
        }}
        .success-msg {{
            display: none;
            background: #d1fae5;
            color: #065f46;
            padding: 12px 16px;
            border-radius: 8px;
            margin-top: 16px;
            font-weight: 500;
            text-align: center;
        }}
        .error-msg {{
            display: none;
            background: #fee2e2;
            color: #991b1b;
            padding: 12px 16px;
            border-radius: 8px;
            margin-top: 16px;
            font-weight: 500;
            text-align: center;
        }}
        .jd-box {{
            background: #f8fafc;
            border: 1px solid #e5e7eb;
            border-radius: 8px;
            padding: 14px 16px;
            font-size: 13px;
            color: #374151;
            line-height: 1.7;
            max-height: 220px;
            overflow-y: auto;
            white-space: pre-wrap;
            word-break: break-word;
            margin-bottom: 24px;
        }}
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <div class="header-icon">🔍</div>
            <div>
                <h1>JD Skill Review</h1>
                <div class="subtitle">{file_name}</div>
            </div>
        </div>

        <div class="status-badge">⏳ {status.upper()}</div>

        <div class="meta-grid">
            <div class="meta-item">
                <div class="meta-label">Job Title</div>
                <div class="meta-value">{job_title}</div>
            </div>
            <div class="meta-item">
                <div class="meta-label">Confidence Score</div>
                <div class="meta-value">{confidence:.0%}</div>
                <div class="confidence-bar">
                    <div class="confidence-fill"></div>
                </div>
            </div>
            <div class="meta-item">
                <div class="meta-label">Skills Extracted</div>
                <div class="meta-value">{len(skills)} skills</div>
            </div>
        </div>

        <div class="section-title">Job Description</div>
        <div class="jd-box">{jd_text if jd_text else "No job description text available."}</div>

        <div class="section-title">
            Extracted Skills
            <span class="skill-count" id="skill-counter">{len(skills)} skills</span>
        </div>

        <div class="skills-container" id="skills-container">
            {skills_tags}
        </div>

        <div class="add-skill-row">
            <input
                type="text"
                class="add-input"
                id="new-skill-input"
                placeholder="Add a skill (e.g. FastAPI, Redis...)"
                onkeydown="if(event.key==='Enter') addSkill()"
            />
            <button class="add-btn" onclick="addSkill()">+ Add</button>
        </div>

        <div class="action-row">
            <button class="btn btn-approve" onclick="submitAction('approve')">
                ✅ Approve
            </button>
            <button class="btn btn-edit" onclick="submitAction('edit')">
                ✏️ Save Edits
            </button>
            <button class="btn btn-reject" onclick="submitAction('reject')">
                ❌ Reject
            </button>
        </div>

        <div class="success-msg" id="success-msg"></div>
        <div class="error-msg" id="error-msg"></div>
    </div>

    <script>
        let skills = {skills_json};
        const docId = "{doc_id}";
        const callbackUrl = "{CALLBACK_BASE_URL}";

        function renderSkills() {{
            const container = document.getElementById('skills-container');
            const counter   = document.getElementById('skill-counter');
            container.innerHTML = skills.map((skill, i) => `
                <div class="skill-tag" id="skill-${{i}}">
                    ${{skill}}
                    <span class="remove-btn" onclick="removeSkill(${{i}})">×</span>
                </div>
            `).join('');
            counter.textContent = skills.length + ' skills';
        }}

        function removeSkill(index) {{
            skills.splice(index, 1);
            renderSkills();
        }}

        function addSkill() {{
            const input = document.getElementById('new-skill-input');
            const skill = input.value.trim();
            if (skill && !skills.includes(skill)) {{
                skills.push(skill);
                renderSkills();
                input.value = '';
            }}
            input.focus();
        }}

        async function submitAction(action) {{
            const successMsg = document.getElementById('success-msg');
            const errorMsg   = document.getElementById('error-msg');
            successMsg.style.display = 'none';
            errorMsg.style.display   = 'none';

            try {{
                const response = await fetch(callbackUrl + '/review_callback', {{
                    method: 'POST',
                    headers: {{'Content-Type': 'application/json'}},
                    body: JSON.stringify({{
                        doc_id: docId,
                        action: action,
                        skills: action !== 'reject' ? skills : []
                    }})
                }});

                if (response.ok) {{
                    const messages = {{
                        'approve': '✅ Approved successfully! Skills stored.',
                        'edit':    '✏️ Edits saved successfully!',
                        'reject':  '❌ Rejected successfully.'
                    }};
                    successMsg.textContent    = messages[action];
                    successMsg.style.display  = 'block';

                    // Disable buttons after action
                    document.querySelectorAll('.btn').forEach(b => b.disabled = true);
                    document.querySelector('.status-badge').textContent =
                        action === 'reject' ? '❌ REJECTED' : '✅ ACTIONED';
                }} else {{
                    errorMsg.textContent   = 'Error: ' + response.status + ' — please try again.';
                    errorMsg.style.display = 'block';
                }}
            }} catch(e) {{
                errorMsg.textContent   = 'Network error — please try again.';
                errorMsg.style.display = 'block';
            }}
        }}
    </script>
</body>
</html>"""

    return (html, 200, {"Content-Type": "text/html"})
