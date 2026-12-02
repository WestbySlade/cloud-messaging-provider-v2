# Cloud Messaging Provider v2

KSU IS 4880 Senior Capstone Project for Manhattan Associates.

## Architecture
- **Backend Framework**: FastAPI (Python 3.11)
- **Database**: Cloud SQL PostgreSQL (`cmp-postgres-db`) storing `messages` and `secondary_messages`
- **Pub/Sub**: Cloud Pub/Sub topic `manhattan-messaging-topic` with push subscriptions `manhattan-messaging-sub-primary` and `manhattan-messaging-sub-secondary`
- **Deployment**: Google Cloud Run (`cmp-web-service`)

## Features
- **Publisher UI** (`/publisher`): Allows publishing messages with optional custom UUIDs or auto-generated RFC 4122 UUIDv4, as well as rapid batch testing.
- **Consumer Dashboard UI** (`/dashboard`): Displays KPI metrics, full filterable/sortable/searchable message grid with duplicate highlighting (`is_duplicate`), and secondary audit log.
- **Pre-Insert Duplicate Detection**: Enforces exact pre-insert checks for duplicate `message_id` records in the primary push handler.
