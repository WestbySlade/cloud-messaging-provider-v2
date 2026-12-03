import os
import json
import uuid
import base64
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import RedirectResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import psycopg2
from psycopg2.extras import RealDictCursor
from google.cloud import pubsub_v1

# ---------- settings ----------
# DB_PASS has no default on purpose, set it as an environment variable
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "cloud-messaging-provider-ksu")
PUBSUB_TOPIC_ID = os.getenv("PUBSUB_TOPIC_ID", "manhattan-messaging-topic")
INSTANCE_CONNECTION_NAME = os.getenv("INSTANCE_CONNECTION_NAME")
DB_NAME = os.getenv("DB_NAME", "messaging_db")
SECONDARY_DB_NAME = os.getenv("SECONDARY_DB_NAME", "secondary_messaging_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS")

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(GCP_PROJECT_ID, PUBSUB_TOPIC_ID)


# ---------- database ----------
def get_db_connection():
    # on Cloud Run we connect through the Cloud SQL socket, locally we use host/port
    if INSTANCE_CONNECTION_NAME:
        return psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASS,
            host=f"/cloudsql/{INSTANCE_CONNECTION_NAME}",
        )
    return psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS,
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
    )


def get_secondary_db_connection():
    if INSTANCE_CONNECTION_NAME:
        return psycopg2.connect(
            dbname=SECONDARY_DB_NAME,
            user=DB_USER,
            password=DB_PASS,
            host=f"/cloudsql/{INSTANCE_CONNECTION_NAME}",
        )
    return psycopg2.connect(
        dbname=SECONDARY_DB_NAME,
        user=DB_USER,
        password=DB_PASS,
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
    )


def init_db():
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS messages (
                record_id SERIAL PRIMARY KEY,
                message_id VARCHAR(255) NOT NULL,
                content TEXT NOT NULL,
                is_duplicate BOOLEAN NOT NULL DEFAULT FALSE,
                original_timestamp TIMESTAMPTZ,
                received_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        # message_id is NOT unique here because duplicates are saved and flagged
        cur.execute("ALTER TABLE messages DROP CONSTRAINT IF EXISTS messages_message_id_key")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_messages_message_id ON messages(message_id)")
        conn.commit()
        conn.close()

        sec_conn = get_secondary_db_connection()
        sec_cur = sec_conn.cursor()
        sec_cur.execute(
            """
            CREATE TABLE IF NOT EXISTS secondary_messages (
                record_id SERIAL PRIMARY KEY,
                message_id VARCHAR(255) NOT NULL,
                content TEXT NOT NULL,
                original_timestamp TIMESTAMPTZ,
                received_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        sec_conn.commit()
        sec_conn.close()
        print("Tables are ready")
    except Exception as e:
        print("Could not set up the database:", e)


# ---------- app setup ----------
app = FastAPI(title="Cloud Messaging Provider")
init_db()

os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def home():
    return RedirectResponse(url="/publisher")


@app.get("/publisher")
def publisher_page():
    return FileResponse("static/publisher.html")


@app.get("/dashboard")
def dashboard_page():
    return FileResponse("static/dashboard.html")


# ---------- publisher side ----------
class PublishRequest(BaseModel):
    content: str
    message_id: str | None = None


class PublishBatchRequest(BaseModel):
    count: int = 5


def send_to_pubsub(message_id, content):
    # build the message, send it to the topic, and wait for Google's id back
    timestamp = datetime.now(timezone.utc).isoformat()
    payload = {
        "message_id": message_id,
        "content": content,
        "original_timestamp": timestamp,
    }
    future = publisher.publish(topic_path, json.dumps(payload).encode("utf-8"))
    return future.result(), timestamp


@app.post("/api/publish", status_code=201)
def publish_message(req: PublishRequest):
    content = (req.content or "").strip()
    if not content:
        raise HTTPException(status_code=400, detail="Content cannot be empty")

    # user can type their own id (used to test duplicates), otherwise make one
    if req.message_id and req.message_id.strip():
        try:
            message_id = str(uuid.UUID(req.message_id.strip(), version=4))
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid UUIDv4 format for message_id")
    else:
        message_id = str(uuid.uuid4())

    # Check if this message_id was already sent before still publishing it
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM messages WHERE message_id = %s LIMIT 1", (message_id,))
    already_sent = cur.fetchone() is not None
    conn.close()

    # Still send it through to Pub/Sub so the subscriber can detect & flag the duplicate
    gcp_id, timestamp = send_to_pubsub(message_id, content)

    if already_sent:
        return {
            "status": "duplicate_warning",
            "error": "Already sent: duplicate message_id detected, still sent through to topic.",
            "message_id": message_id,
            "gcp_message_id": gcp_id,
            "original_timestamp": timestamp,
        }

    return {
        "status": "published",
        "message_id": message_id,
        "gcp_message_id": gcp_id,
        "original_timestamp": timestamp,
    }


@app.post("/api/publish-batch", status_code=201)
def publish_batch(req: PublishBatchRequest):
    count = max(1, min(req.count, 50))  # keep it between 1 and 50
    sent = []
    for i in range(1, count + 1):
        message_id = str(uuid.uuid4())
        gcp_id, timestamp = send_to_pubsub(message_id, f"Batch Test Message #{i} of {count}")
        sent.append(
            {
                "message_id": message_id,
                "gcp_message_id": gcp_id,
                "original_timestamp": timestamp,
            }
        )
    return {"status": "published", "count": count, "messages": sent}


# ---------- subscriber side ----------
def decode_pubsub_message(envelope):
    data = base64.b64decode(envelope["message"]["data"]).decode("utf-8")
    return json.loads(data)


@app.post("/api/pubsub/primary")
async def pubsub_primary(request: Request):
    envelope = await request.json()
    if "message" not in envelope or "data" not in envelope["message"]:
        return Response(status_code=400, content="Bad Pub/Sub message")

    msg = decode_pubsub_message(envelope)
    message_id = str(msg.get("message_id", "")).strip()
    if not message_id:
        return Response(status_code=400, content="Missing message_id")

    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM messages WHERE message_id = %s LIMIT 1", (message_id,))
    already_seen = cur.fetchone() is not None
    cur.execute(
        "INSERT INTO messages (message_id, content, is_duplicate, original_timestamp) "
        "VALUES (%s, %s, %s, %s)",
        (message_id, msg.get("content"), already_seen, msg.get("original_timestamp")),
    )
    conn.commit()
    conn.close()
    return Response(status_code=204)


@app.post("/api/pubsub/secondary")
async def pubsub_secondary(request: Request):
    envelope = await request.json()
    if "message" not in envelope or "data" not in envelope["message"]:
        return Response(status_code=400, content="Bad Pub/Sub message")

    msg = decode_pubsub_message(envelope)
    conn = get_secondary_db_connection()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO secondary_messages (message_id, content, original_timestamp) "
        "VALUES (%s, %s, %s)",
        (str(msg.get("message_id", "")).strip(), msg.get("content"), msg.get("original_timestamp")),
    )
    conn.commit()
    conn.close()
    return Response(status_code=204)


# ---------- viewing/sorting/filtering ----------
SORT_COLUMNS = ["received_at", "original_timestamp", "message_id", "record_id"]


@app.get("/api/messages")
def get_messages(
    filter: str = "all",
    sort_by: str = "received_at",
    order: str = "desc",
    search: str = "",
):
    if sort_by not in SORT_COLUMNS:
        sort_by = "received_at"
    direction = "ASC" if order.lower() == "asc" else "DESC"

    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    cur.execute("SELECT COUNT(*) AS n FROM messages")
    total = cur.fetchone()["n"]
    cur.execute("SELECT COUNT(*) AS n FROM messages WHERE is_duplicate = TRUE")
    duplicates = cur.fetchone()["n"]

    sql = (
        "SELECT record_id, message_id, content, is_duplicate, original_timestamp, received_at "
        "FROM messages WHERE 1=1"
    )
    params = []
    if filter == "originals":
        sql += " AND is_duplicate = FALSE"
    elif filter == "duplicates":
        sql += " AND is_duplicate = TRUE"
    if search:
        sql += " AND (message_id ILIKE %s OR content ILIKE %s)"
        params += [f"%{search}%", f"%{search}%"]
    sql += f" ORDER BY {sort_by} {direction}"

    cur.execute(sql, params)
    messages = cur.fetchall()
    conn.close()

    sec_conn = get_secondary_db_connection()
    sec_cur = sec_conn.cursor(cursor_factory=RealDictCursor)
    sec_cur.execute(
        "SELECT record_id, message_id, content, original_timestamp, received_at "
        "FROM secondary_messages ORDER BY received_at DESC LIMIT 50"
    )
    secondary = sec_cur.fetchall()
    sec_conn.close()

    return {
        "kpi": {"total": total, "originals": total - duplicates, "duplicates": duplicates},
        "messages": messages,
        "secondary_messages": secondary,
    }
