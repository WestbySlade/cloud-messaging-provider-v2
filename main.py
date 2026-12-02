import os
import json
import uuid
import base64
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request, Response, Query
from fastapi.responses import RedirectResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import psycopg2
from psycopg2.extras import RealDictCursor
from google.cloud import pubsub_v1

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "cloud-messaging-provider-ksu")
PUBSUB_TOPIC_ID = os.getenv("PUBSUB_TOPIC_ID", "manhattan-messaging-topic")
INSTANCE_CONNECTION_NAME = os.getenv("INSTANCE_CONNECTION_NAME")
DB_NAME = os.getenv("DB_NAME", "messaging_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "KsuCapstone2026!")

publisher_client = pubsub_v1.PublisherClient()
topic_path = publisher_client.topic_path(GCP_PROJECT_ID, PUBSUB_TOPIC_ID)


def get_db_connection():
    if INSTANCE_CONNECTION_NAME:
        return psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASS,
            host=f"/cloudsql/{INSTANCE_CONNECTION_NAME}",
        )
    else:
        return psycopg2.connect(
            dbname=DB_NAME,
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
            );
            """
        )
        cur.execute(
            """
            ALTER TABLE messages DROP CONSTRAINT IF EXISTS messages_message_id_key;
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_messages_message_id ON messages(message_id);
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS secondary_messages (
                record_id SERIAL PRIMARY KEY,
                message_id VARCHAR(255),
                content TEXT,
                original_timestamp TIMESTAMPTZ,
                received_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        conn.commit()
        cur.close()
        conn.close()
        print("Database tables initialized successfully.")
    except Exception as e:
        print(f"Error initializing DB: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Cloud Messaging Provider", lifespan=lifespan)

os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def read_root():
    return RedirectResponse(url="/publisher")


@app.get("/publisher")
def get_publisher():
    return FileResponse("static/publisher.html")


@app.get("/dashboard")
def get_dashboard():
    return FileResponse("static/dashboard.html")


class PublishRequest(BaseModel):
    content: str
    message_id: str | None = None


class PublishBatchRequest(BaseModel):
    count: int = 5


@app.post("/api/publish", status_code=201)
def publish_message(req: PublishRequest):
    content = req.content.strip() if req.content else ""
    if not content:
        raise HTTPException(status_code=400, detail="Content cannot be empty")

    if req.message_id and req.message_id.strip():
        msg_id_str = req.message_id.strip()
        try:
            val = uuid.UUID(msg_id_str, version=4)
            msg_id_str = str(val)
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid UUIDv4 format for message_id")
    else:
        msg_id_str = str(uuid.uuid4())

    orig_ts = datetime.now(timezone.utc).isoformat()
    payload = {
        "message_id": msg_id_str,
        "content": content,
        "original_timestamp": orig_ts,
    }
    data_bytes = json.dumps(payload).encode("utf-8")

    future = publisher_client.publish(topic_path, data_bytes)
    gcp_msg_id = future.result()

    return {
        "status": "published",
        "message_id": msg_id_str,
        "gcp_message_id": gcp_msg_id,
        "original_timestamp": orig_ts,
    }


@app.post("/api/publish-batch", status_code=201)
def publish_batch(req: PublishBatchRequest):
    count = max(1, min(req.count, 50))
    published = []
    for i in range(1, count + 1):
        msg_id_str = str(uuid.uuid4())
        orig_ts = datetime.now(timezone.utc).isoformat()
        payload = {
            "message_id": msg_id_str,
            "content": f"Batch Test Message #{i} of {count}",
            "original_timestamp": orig_ts,
        }
        data_bytes = json.dumps(payload).encode("utf-8")
        future = publisher_client.publish(topic_path, data_bytes)
        published.append(
            {
                "message_id": msg_id_str,
                "gcp_message_id": future.result(),
                "original_timestamp": orig_ts,
            }
        )
    return {"status": "published", "count": count, "messages": published}


@app.post("/api/pubsub/primary")
async def pubsub_primary(request: Request):
    try:
        envelope = await request.json()
        if not envelope or "message" not in envelope or "data" not in envelope["message"]:
            return Response(status_code=400, content="Invalid Pub/Sub envelope")

        data_b64 = envelope["message"]["data"]
        payload_json = base64.b64decode(data_b64).decode("utf-8")
        payload = json.loads(payload_json)

        msg_id = str(payload.get("message_id", "")).strip()
        content = payload.get("content")
        orig_ts = payload.get("original_timestamp")

        if not msg_id:
            return Response(status_code=400, content="Missing message_id in payload")

        conn = get_db_connection()
        cur = conn.cursor()

        # Pre-insert duplicate check before saving to database
        cur.execute("SELECT 1 FROM messages WHERE message_id = %s LIMIT 1;", (msg_id,))
        is_dup = cur.fetchone() is not None

        cur.execute(
            """
            INSERT INTO messages (message_id, content, is_duplicate, original_timestamp)
            VALUES (%s, %s, %s, %s);
            """,
            (msg_id, content, is_dup, orig_ts),
        )
        conn.commit()
        cur.close()
        conn.close()
        return Response(status_code=204)
    except Exception as e:
        print(f"Error processing primary push: {e}")
        return Response(status_code=500, content=str(e))


@app.post("/api/pubsub/secondary")
async def pubsub_secondary(request: Request):
    try:
        envelope = await request.json()
        if not envelope or "message" not in envelope or "data" not in envelope["message"]:
            return Response(status_code=400, content="Invalid Pub/Sub envelope")

        data_b64 = envelope["message"]["data"]
        payload_json = base64.b64decode(data_b64).decode("utf-8")
        payload = json.loads(payload_json)

        msg_id = str(payload.get("message_id", "")).strip()
        content = payload.get("content")
        orig_ts = payload.get("original_timestamp")

        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO secondary_messages (message_id, content, original_timestamp)
            VALUES (%s, %s, %s);
            """,
            (msg_id, content, orig_ts),
        )
        conn.commit()
        cur.close()
        conn.close()
        return Response(status_code=204)
    except Exception as e:
        print(f"Error processing secondary push: {e}")
        return Response(status_code=500, content=str(e))


@app.get("/api/messages")
def get_messages(
    filter: str = Query("all"),
    sort_by: str = Query("received_at"),
    order: str = Query("desc"),
    search: str = Query(""),
):
    valid_sorts = {
        "received_at": "received_at",
        "original_timestamp": "original_timestamp",
        "message_id": "message_id",
        "record_id": "record_id",
    }
    col_sort = valid_sorts.get(sort_by, "received_at")
    col_order = "ASC" if order.lower() == "asc" else "DESC"

    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    cur.execute("SELECT COUNT(*) AS total FROM messages;")
    tot_row = cur.fetchone()
    total_cnt = tot_row["total"] if tot_row else 0

    cur.execute("SELECT COUNT(*) AS originals FROM messages WHERE is_duplicate = FALSE;")
    orig_row = cur.fetchone()
    orig_cnt = orig_row["originals"] if orig_row else 0

    cur.execute("SELECT COUNT(*) AS duplicates FROM messages WHERE is_duplicate = TRUE;")
    dup_row = cur.fetchone()
    dup_cnt = dup_row["duplicates"] if dup_row else 0

    query = "SELECT record_id, message_id, content, is_duplicate, original_timestamp, received_at FROM messages WHERE 1=1"
    params = []

    if filter == "originals":
        query += " AND is_duplicate = FALSE"
    elif filter == "duplicates":
        query += " AND is_duplicate = TRUE"

    if search:
        query += " AND (message_id ILIKE %s OR content ILIKE %s)"
        pattern = f"%{search}%"
        params.extend([pattern, pattern])

    query += f" ORDER BY {col_sort} {col_order}"
    cur.execute(query, params)
    rows = cur.fetchall()

    cur.execute(
        "SELECT record_id, message_id, content, original_timestamp, received_at FROM secondary_messages ORDER BY received_at DESC LIMIT 50;"
    )
    sec_rows = cur.fetchall()

    cur.close()
    conn.close()

    return {
        "kpi": {
            "total": total_cnt,
            "originals": orig_cnt,
            "duplicates": dup_cnt,
        },
        "messages": rows,
        "secondary_messages": sec_rows,
    }
