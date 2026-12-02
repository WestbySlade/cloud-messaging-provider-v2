# Cloud Messaging Provider v2

KSU IS 4880 Senior Capstone Project for Manhattan Associates.

## Architecture
- **Backend Framework**: FastAPI (Python 3.11)
- **Database**: Cloud SQL PostgreSQL (`cmp-postgres-db`) storing published and received messages
- **Pub/Sub**: Cloud Pub/Sub topic `manhattan-messaging-topic` with push subscription `manhattan-messaging-sub-primary`
- **Deployment**: Google Cloud Run (`cmp-web-service`)

## Features
- **Publisher UI (`/publisher`)**: Sends messages with an auto-generated RFC 4122 UUIDv4 or a reused UUID for duplicate testing, plus batch publishing.
- **Consumer Dashboard (`/dashboard`)**: Simple web table for viewing received messages, showing total, original, and duplicate counts with basic filtering, sorting, and keyword search.
- **Pre-Insert Duplicate Detection**: Checks the database for an existing `message_id` before inserting each incoming message and flags repeats with `is_duplicate = true`.
