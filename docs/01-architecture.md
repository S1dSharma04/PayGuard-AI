# PayGuard AI: Phase 1 design

Status: draft for review. Nothing here is built yet. Once we agree on this, Phase 2 starts from it.

This doc is the single place where the design decisions live. When something changes in a later phase, update this file in the same commit, so the doc and the code don't drift apart.

---

## 1. What we are building

PayGuard AI is a simulated payment platform. A customer submits a payment to a merchant. The system stores it, checks it for fraud asynchronously, and then either completes it, fails it, holds it for an analyst, or rejects it. Analysts can browse transactions, see why something was flagged, and ask an assistant questions about the platform. The assistant answers from our own documentation and from the stored facts about a transaction.

What it is not:

- Not a real gateway. No card networks and no real money. No real card numbers ever enter the system. Payment methods are synthetic tokens such as `pm_test_success` or `pm_test_insufficient_funds`, and the API rejects anything that looks like a card number.
- Not a machine-learning fraud system. Fraud scoring is a set of deterministic, weighted rules. We call it rule-based everywhere: in the code, the README and the resume.
- The LLM never makes a decision. It explains decisions that the rule engine and the state machine already made. It has no write access to anything.

The one-paragraph version for an interviewer:

> A customer creates a payment with an idempotency key. The API stores the payment and an outbox event in one database transaction. A relay publishes the event to Kafka. A separate fraud service consumes it, scores it with weighted rules using the payer's recent history, stores the assessment, and publishes the result. The API consumes the result and moves the payment through a guarded state machine: low risk goes to a simulated processor, medium risk waits for an analyst, high risk is rejected. A RAG assistant built on pgvector explains any transaction from the stored facts and our docs.

---

## 2. Requirements

### 2.1 Functional

| ID | Requirement |
| --- | --- |
| FR-1 | A customer can create a payment: amount, currency, merchant, synthetic payment-method token and an optional description. |
| FR-2 | `POST /payments` requires an `Idempotency-Key` header. A retry with the same key and the same body returns the original response. The same key with a different body is rejected. |
| FR-3 | Each payment gets a public, non-guessable `transactionId` (for example `TXN_01JF8Z...`). |
| FR-4 | Payments move through a fixed state machine (section 6). Illegal transitions are rejected and every transition is recorded with a reason. |
| FR-5 | Every new payment is scored for fraud asynchronously. The score is 0–100, mapped to LOW / MEDIUM / HIGH. We store which rules fired and why. |
| FR-6 | LOW risk is processed. MEDIUM goes `ON_HOLD` for an analyst. HIGH is `REJECTED`. |
| FR-7 | An analyst can approve or reject an on-hold payment. |
| FR-8 | Transaction history can be filtered by status, date range, risk level and merchant, with pagination and sorting. |
| FR-9 | Summaries: counts and totals by status and currency over a date range, and fraud counts by level plus the rules that fired most. |
| FR-10 | The assistant answers general questions about the platform from indexed docs and cites its sources. |
| FR-11 | The assistant explains one transaction's outcome using only that transaction's stored facts and the matching rule docs. |
| FR-12 | Users register and log in. Every endpoint except auth, health and API docs needs a JWT. Access is role-based. |

### 2.2 Non-functional

| ID | Requirement | How we'll check it |
| --- | --- | --- |
| NFR-1 | No accepted payment is lost if Kafka is down when it's created. | Integration test: stop Kafka, create a payment, start Kafka, and confirm the event arrives (outbox). |
| NFR-2 | Duplicate Kafka messages never double-apply a state change or create two assessments. | Test: deliver the same event twice and assert one assessment and one transition. |
| NFR-3 | `POST /payments` p95 < 200 ms locally. The fraud check is not on the request path. | A simple load script in Phase 10 (k6 or a JMeter plan), with the measured number written in the README. |
| NFR-4 | The fraud result is applied within a few seconds of creation under normal local load. | A metric for the time from creation to decision. |
| NFR-5 | No secrets in the repo. Everything comes from environment variables, and `.env` is gitignored. | `.env.example` is committed with placeholders only. |
| NFR-6 | Errors never leak stack traces or SQL. They follow one format (RFC 9457 Problem Details). | Tests on the global exception handler. |
| NFR-7 | Every request and event can be traced through the logs by a correlation ID. | The ID is in the MDC, passed in a Kafka header and printed in JSON logs. |
| NFR-8 | The whole thing starts with `docker compose up` and runs without any AI API key. | A stub AI provider is the default when no key is set. |
| NFR-9 | Business logic is covered by unit tests, and Kafka and DB behaviour by Testcontainers tests. | `mvn verify` runs both. A coverage report is generated, but we don't chase a number. |

### 2.3 Explicitly out of scope

Refunds and chargebacks, multi-currency conversion, real 3-D Secure, a frontend, Kubernetes, and a schema registry. Each is a reasonable "how would you extend this" interview answer. None is worth the time now.

---

## 3. Key decisions

Short ADR-style notes. These are the things an interviewer is most likely to push on.

**D1. Two deployable services, not five.**
We have `payguard-api` (auth, payments, transactions, assistant) and `fraud-service`.
Why: fraud scoring is the one part with a real reason to be separate. It is a different workload (consume, score, publish), it would scale independently, and a bug or redeploy there should not take payments down. Splitting payments from transactions, or the assistant into its own service, would add network hops and distributed-transaction problems for no benefit at this size.
Rejected: one service per bullet in the brief. That is the "microservices because microservices" design interviewers are wary of.
Inside `payguard-api` the code is split into modules by package (`payment`, `transaction`, `assistant`, `auth`), with rules about who may call whom. Splitting further later is then a mechanical change.

**D2. Database per service, on one Postgres instance.**
Each service owns one schema (`payguard`, `fraud`) and connects with its own DB user, which only has rights on its own schema. Neither service can query the other's tables, even by accident. We get the isolation without running two Postgres containers.

**D3. Money is stored as `BIGINT` minor units plus an ISO currency code.**
₹1,250.50 is stored as `125050`, `INR`. This avoids floating-point rounding entirely, and `long` arithmetic is cheap. The API accepts a decimal string and converts it using the currency's fraction digits. Supported currencies to start: INR, USD, EUR.
Rejected: `double` (rounding errors), and `NUMERIC` with `BigDecimal` (correct but heavier, and easy to compare wrong with `equals`).

**D4. Internal `BIGINT` primary keys, with a public opaque `transaction_id`.**
Sequential keys are small and index well, but exposing them lets anyone guess other IDs and count our volume. Clients only ever see `TXN_` plus a ULID, which is unique, URL-safe and time-sortable.

**D5. The transactional outbox, not "save, then send to Kafka".**
If we write to the DB and then call `kafkaTemplate.send()`, a crash between the two loses the event or publishes one for a rolled-back payment. Instead, the payment row and an `outbox_events` row are written in the same DB transaction. A relay publishes pending rows and marks them as sent. Section 8.4 has the details.

**D6. At-least-once delivery with idempotent consumers.**
We accept that Kafka plus a relay can deliver an event more than once, and make every consumer safe to repeat. Kafka's exactly-once transactions only cover Kafka-to-Kafka. Our side effects are DB writes, so we need consumer idempotency anyway.

**D7. Fraud scoring uses weighted rules, with the rule version stored on each assessment.**
Every assessment records which rules fired, their points, and the rule-set version. Then "why was this flagged?" has an exact answer, and changing a threshold doesn't silently rewrite history.

**D8. The RAG store is pgvector in the same Postgres.**
It's one less system to run. The knowledge base is small (dozens of docs, hundreds of chunks), and an HNSW index in pgvector is far more than enough.
Rejected for now: Pinecone, Weaviate and Qdrant. They're worth it at millions of vectors or with heavy filtering needs, not here.

**D9. Thin AI interfaces of our own, with a provider chosen by config.**
`ChatModelClient` and `EmbeddingClient` are two small interfaces. The default chat implementation uses the official Anthropic Java SDK (`com.anthropic:anthropic-java`) with Claude. The model name comes from config, default `claude-opus-5-5`, and you can point it at a cheaper model if cost matters. A `stub` implementation returns canned text, so tests and keyless runs work. Anthropic doesn't offer an embedding model, so embeddings are a separate provider: Voyage AI (hosted, needs a key) or Ollama with `mxbai-embed-large` (local and free). Both produce 1024-dimension vectors, so the column size doesn't change when you switch.
Rejected: Spring AI. It's a reasonable choice and worth naming in interviews, but wrapping it would hide exactly the parts (retrieval, prompt assembly, grounding) you need to be able to explain line by line.

**D10. Errors use Problem Details, and successful responses are not wrapped in an envelope.**
Spring 6 supports RFC 9457 `ProblemDetail` out of the box, so every error has the same shape (`type`, `title`, `status`, `detail`, plus our `code` and `correlationId`). Successful responses return the resource itself, and lists return a page object. A `{ "success": true, "data": ... }` wrapper around everything duplicates what HTTP status codes already say.

**D11. JWTs are validated with Spring Security's resource-server support, not a hand-written filter.**
`payguard-api` issues HS256 tokens at login, and both services validate them with `NimbusJwtDecoder`. The shared secret comes from an environment variable. The production upgrade path is RS256 with a JWKS endpoint, so services hold only a public key. Section 11 explains why we don't start there.

**D12. Java 21 and Spring Boot 3.5.x.**
Java 21 is the current LTS that your brief allows. It gives us records, pattern-matching `switch` and sealed types, which keep the event and state-machine code tight. Your machine has JDK 17 right now. The Docker build uses a 21 image regardless, but you'll want JDK 21 locally for running from the IDE. Spring Boot 4 is out, but your brief says 3.x, and 3.5 is the last 3.x line. We'll pin the exact patch version in Phase 2.

---

## 4. High-level architecture

```mermaid
flowchart TB
    client["Client<br/>Swagger UI / curl / Postman"]

    subgraph api["payguard-api :8080"]
        apiMods["auth · payment · transaction · assistant<br/>outbox relay · fraud result consumer"]
    end

    subgraph fraud["fraud-service :8082"]
        fraudMods["payment event consumer · rule engine<br/>fraud API · outbox relay"]
    end

    subgraph kafka["Kafka (KRaft, single broker)"]
        t1[["payments.events.v1"]]
        t2[["fraud.assessments.v1"]]
        dlt[["*.DLT (poison messages)"]]
    end

    s1[("Postgres schema: payguard<br/>+ pgvector chunks")]
    s2[("Postgres schema: fraud")]
    ai["LLM API (Claude by default)<br/>Embeddings (Voyage or Ollama)"]

    client -->|"REST + JWT"| apiMods
    client -->|"REST + JWT, /fraud/**"| fraudMods

    apiMods --> s1
    fraudMods --> s2

    apiMods -->|"PaymentCreated, PaymentStatusChanged"| t1
    t1 --> fraudMods
    fraudMods -->|FraudAssessmentCompleted| t2
    t2 --> apiMods

    t1 -.-> dlt
    t2 -.-> dlt

    apiMods -->|assistant only| ai
```

Both Postgres schemas live in one Postgres 17 instance (see D2). The component breakdown inside each service is in section 5.

There's no API gateway. The client calls the fraud service's port directly for `/api/v1/fraud/**`. Adding Spring Cloud Gateway in front is a small, optional step for Phase 10. It's useful to mention as a next step, but it isn't needed to show anything.

---

## 5. Service responsibilities

### 5.1 `payguard-api`

| Module | Owns | Does not do |
| --- | --- | --- |
| `auth` | Registration, login, password hashing (BCrypt), issuing JWTs, the `users` table. | Authorization rules for other modules. Those live with each controller. |
| `payment` | Payment creation, validation, idempotency, the state machine, the simulated processor, writing the outbox, consuming fraud results. The `payments`, `payment_status_history`, `idempotency_records` and `outbox_events` tables. | Fraud scoring. Reporting queries. |
| `transaction` | The read side: history with filters, a single transaction's full timeline, summaries, and the analyst review action. It reads the payment tables and changes state only through `payment`'s service. | Writing payment rows directly. That keeps state changes in one place. |
| `assistant` | Document ingestion, chunking, embeddings, retrieval, prompt assembly, calling the LLM, and storing conversations. The `knowledge_*` and `ai_*` tables. | Changing anything outside its own tables. |
| `common` | The error handler, correlation-ID filter, money type and base config. | Business logic. |

Dependency direction: `transaction`, `assistant` → `payment` (through its public service interfaces only). Nothing depends on `assistant`. We'll enforce this with an ArchUnit test in Phase 9, so it isn't only a convention.

### 5.2 `fraud-service`

- Consumes `payments.events.v1`.
- Keeps a local projection of payment activity (`payment_snapshots`) so the velocity and history rules have data. It never calls `payguard-api` for this.
- Runs the rule engine, stores the `fraud_assessments` and `fraud_rule_hits` tables, and writes the outbox.
- Serves `/api/v1/fraud/**` (analyst and admin only).

### 5.3 Shared module: `payguard-events`

A small jar with the event records (`PaymentCreated`, `PaymentStatusChanged`, `FraudAssessmentCompleted`) and the envelope. Both services depend on it.

Trade-off to be ready for: sharing a jar couples the two services' build cycles. In a monorepo that's acceptable. In a larger organization you'd publish schemas (Avro or Protobuf) to a schema registry and let each side generate its own classes. We use a tolerant reader (ignore unknown fields) plus a version field, so additive changes don't break the other side.

---

## 6. Payment lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING : payment accepted
    PENDING --> COMPLETED : LOW risk, processor approves
    PENDING --> FAILED : LOW risk, processor declines
    PENDING --> ON_HOLD : MEDIUM risk
    PENDING --> REJECTED : HIGH risk
    ON_HOLD --> COMPLETED : analyst approves, processor approves
    ON_HOLD --> FAILED : analyst approves, processor declines
    ON_HOLD --> REJECTED : analyst rejects
    COMPLETED --> [*]
    FAILED --> [*]
    REJECTED --> [*]
```

- `FAILED` and `REJECTED` are different on purpose. `FAILED` means the (simulated) processor declined it, for example insufficient funds or an expired payment method: nothing suspicious, just unsuccessful. `REJECTED` means we refused it on risk grounds. The assistant's "difference between a successful and failed transaction" answer comes straight from this.
- The simulated processor is a small class inside `payment`. Its outcome is deterministic, based on the token: `pm_test_success` approves, `pm_test_insufficient_funds` and `pm_test_expired` decline, and `pm_test_processor_error` throws, so we can test error paths. It isn't random, so tests are repeatable.
- Allowed transitions live in one place (an enum method `canTransitionTo`). Each change writes a `payment_status_history` row in the same transaction.
- Concurrency: the `payments` table has a `version` column (JPA `@Version`). If two analysts approve the same on-hold payment at once, one commit succeeds and the other gets a conflict (HTTP 409). A duplicate fraud event finds the payment no longer `PENDING`, and the state guard ignores it.
- A payment stuck in `PENDING` (for example, the fraud service is down) is not auto-failed. It shows up in a metric and a filter, and is processed as soon as the fraud service catches up. That's the benefit of the outbox and of Kafka retaining events.

---

## 7. Database design

PostgreSQL 17 with the pgvector extension, using the `pgvector/pgvector:pg17` image. Migrations use Flyway, with one migration folder per service. Flyway is chosen over Liquibase because plain SQL migrations are easier to read and review, and we don't need database portability.

### 7.1 ER diagram (overview)

```mermaid
erDiagram
    users ||--o{ payments : "pays"
    merchants ||--o{ payments : "receives"
    payments ||--o{ payment_status_history : "has"
    users ||--o{ idempotency_records : "sends"
    payments |o--o| idempotency_records : "created by"
    users ||--o{ ai_conversations : "starts"
    ai_conversations ||--o{ ai_messages : "contains"
    knowledge_documents ||--o{ knowledge_chunks : "split into"

    users {
        bigint id PK
        varchar email UK
        varchar password_hash
        varchar full_name
        varchar role "CUSTOMER, ANALYST, ADMIN"
        char country
        timestamptz created_at
    }
    merchants {
        bigint id PK
        varchar name
        char mcc "merchant category code"
        char country
    }
    payments {
        bigint id PK
        varchar transaction_id UK "TXN_ + ULID"
        bigint user_id FK
        bigint merchant_id FK
        bigint amount_minor "check > 0"
        char currency
        varchar payment_method_token
        varchar description
        char country
        varchar status
        varchar risk_level "null until assessed"
        smallint risk_score
        jsonb risk_reasons "copy of rule hits from event"
        varchar failure_reason
        bigint version "optimistic lock"
        timestamptz created_at
        timestamptz updated_at
    }
    payment_status_history {
        bigint id PK
        bigint payment_id FK
        varchar from_status
        varchar to_status
        varchar reason
        varchar changed_by
        timestamptz changed_at
    }
    idempotency_records {
        bigint id PK
        bigint user_id FK
        varchar idempotency_key
        char request_hash "SHA-256 of body"
        varchar state "IN_PROGRESS, COMPLETED"
        smallint response_status
        jsonb response_body
        bigint payment_id FK
        timestamptz expires_at
    }
    ai_conversations {
        bigint id PK
        bigint user_id FK
        timestamptz created_at
    }
    ai_messages {
        bigint id PK
        bigint conversation_id FK
        varchar role "USER, ASSISTANT"
        text content
        varchar transaction_id "optional context"
        jsonb sources "chunk ids and scores"
        varchar model
        int input_tokens
        int output_tokens
        timestamptz created_at
    }
    knowledge_documents {
        bigint id PK
        varchar source_path UK
        varchar title
        varchar doc_type
        char content_hash
        timestamptz indexed_at
    }
    knowledge_chunks {
        bigint id PK
        bigint document_id FK
        int chunk_index
        text content
        int token_count
        varchar embedding_model
        vector embedding "1024 dims"
    }
```

Also in the `payguard` schema, not drawn above: `outbox_events` and `processed_events` (section 8).

The `fraud` schema, owned by `fraud-service`:

```mermaid
erDiagram
    fraud_assessments ||--|{ fraud_rule_hits : "made of"

    fraud_assessments {
        bigint id PK
        varchar transaction_id UK "one assessment per payment"
        bigint payer_id
        smallint risk_score
        varchar risk_level
        varchar rule_set_version
        timestamptz assessed_at
    }
    fraud_rule_hits {
        bigint id PK
        bigint assessment_id FK
        varchar rule_code
        smallint points
        jsonb details "observed vs threshold"
    }
    payment_snapshots {
        varchar transaction_id PK
        bigint payer_id
        bigint merchant_id
        char mcc
        bigint amount_minor
        char currency
        char country
        varchar status
        timestamptz created_at
    }
```

Plus the `outbox_events` and `processed_events` tables in the `fraud` schema.

### 7.2 Why it looks like this

- **There's no separate `transactions` table.** The brief listed one, but in this design a "transaction" is a payment plus its history and risk data. A second table holding the same amount, status and dates would need syncing and would eventually disagree with `payments`. The transaction endpoints read `payments` joined to `payment_status_history`. If reporting ever got heavy, the next step would be a read replica or a materialized view, not a hand-synced copy. Be ready to explain this choice, because the brief asked for the table.
- **`risk_reasons` is a JSONB copy on `payments`.** The fraud service owns the real `fraud_rule_hits`. The API keeps the snapshot that arrived in the event, so the assistant and transaction views can show reasons without a synchronous call to the fraud service. That's deliberate duplication across a service boundary: the event is the contract. Inside one service we normalize (`fraud_rule_hits` is a real table, so "which rule fires most" is a plain `GROUP BY`).
- **`payment_snapshots` in the fraud schema** is the fraud service's own view of payment activity, built from events. Velocity rules query it with an index on `(payer_id, created_at)`. It's eventually consistent, and that's fine for scoring.
- **Single role per user** (a `role` column, not a `user_roles` join table). Three fixed roles, no many-to-many need. It's an easy migration later if that changes.
- **`idempotency_records` is unique on `(user_id, idempotency_key)`.** Keys are scoped per user, so two customers can't collide. The unique constraint, not application code, is what stops two concurrent requests with the same key.
- **Check constraints** for `amount_minor > 0`, `currency IN (...)`, and `status` and `risk_level` value lists. The database rejects bad data even if a bug slips past validation.
- **Timestamps** are `timestamptz` everywhere, stored in UTC.

### 7.3 Index plan (first pass)

| Table | Index | Serves |
| --- | --- | --- |
| payments | unique `(transaction_id)` | lookup by public ID |
| payments | `(user_id, created_at DESC)` | a customer's own history |
| payments | `(status, created_at DESC)` | filter by status and date |
| payments | `(risk_level, created_at DESC)` | filter by risk |
| payment_status_history | `(payment_id, changed_at)` | one payment's timeline |
| idempotency_records | unique `(user_id, idempotency_key)`; `(expires_at)` | dedupe; cleanup job |
| outbox_events | partial `(created_at) WHERE published_at IS NULL` | the relay's polling query stays tiny |
| payment_snapshots | `(payer_id, created_at DESC)` | velocity and history rules |
| fraud_assessments | unique `(transaction_id)`; `(risk_level, assessed_at DESC)` | dedupe; the high-risk list |
| knowledge_chunks | HNSW on `embedding vector_cosine_ops` | similarity search |

We'll check the important ones with `EXPLAIN ANALYZE` on seeded data in Phase 6. Being able to show a query plan in an interview is worth more than the index list.

---

## 8. Kafka event flow

### 8.1 Topics

| Topic | Producer | Consumer | Key | Why this key |
| --- | --- | --- | --- | --- |
| `payments.events.v1` | payguard-api (outbox) | fraud-service | payer user ID | All events for one payer land on one partition, in order. Velocity counts for a payer are computed by one consumer thread at a time, so there are no races. |
| `fraud.assessments.v1` | fraud-service (outbox) | payguard-api | transaction ID | Ordering only matters per payment. |
| `payments.events.v1.DLT`, `fraud.assessments.v1.DLT` | Spring Kafka error handler | a person reading logs or a replay tool | same as source | Poison messages park here instead of blocking the partition. |

`payments.events.v1` carries two event types, `PaymentCreated` and `PaymentStatusChanged`, on one topic, so a payer's creation and later failure stay in order relative to each other. The fraud service uses status changes for the "repeated failures" rule.

Local setup: 3 partitions per topic and a replication factor of 1 (single broker). We'll say plainly in the README that production would use RF=3 and `min.insync.replicas=2`.

### 8.2 Event envelope

```json
{
  "eventId": "0b5c6d0e-4f0a-4c4e-9d43-6c2b7f0c1a9e",
  "eventType": "PaymentCreated",
  "eventVersion": 1,
  "occurredAt": "2026-12-22T10:15:30Z",
  "correlationId": "c-7f3a9b",
  "payload": {
    "transactionId": "TXN_01JFA3Q8V6Z4N2K7R9M1C5B8DE",
    "payerId": 42,
    "merchantId": 7,
    "mcc": "5411",
    "amountMinor": 125050,
    "currency": "INR",
    "country": "IN",
    "createdAt": "2026-12-22T10:15:30Z"
  }
}
```

`FraudAssessmentCompleted.payload` carries `transactionId`, `riskScore`, `riskLevel`, `ruleSetVersion` and a `ruleHits` list (`code`, `points`, `detail`).

`eventId` is generated once, when the outbox row is written. If the relay sends the same row twice, both copies have the same `eventId`, and that's what consumers use to detect duplicates.

### 8.3 End-to-end sequence

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant API as payguard-api
    participant DB1 as Postgres (payguard)
    participant K as Kafka
    participant F as fraud-service
    participant DB2 as Postgres (fraud)

    C->>API: POST /api/v1/payments + Idempotency-Key
    API->>DB1: BEGIN
    API->>DB1: insert idempotency_record (IN_PROGRESS)
    API->>DB1: insert payment (PENDING) + status history
    API->>DB1: insert outbox_event (PaymentCreated)
    API->>DB1: update idempotency_record (COMPLETED, response)
    API->>DB1: COMMIT
    API-->>C: 201 Created {transactionId, status: PENDING}

    loop every 500 ms
        API->>DB1: select unpublished outbox rows (FOR UPDATE SKIP LOCKED)
        API->>K: send to payments.events.v1 (acks=all)
        API->>DB1: mark published_at
    end

    K->>F: PaymentCreated
    F->>DB2: BEGIN
    F->>DB2: insert processed_event (eventId) — duplicate means skip
    F->>DB2: upsert payment_snapshot
    F->>F: run rules, compute score and level
    F->>DB2: insert assessment + rule hits
    F->>DB2: insert outbox_event (FraudAssessmentCompleted)
    F->>DB2: COMMIT
    F->>K: relay publishes to fraud.assessments.v1

    K->>API: FraudAssessmentCompleted
    API->>DB1: BEGIN, insert processed_event
    alt LOW
        API->>API: simulated processor
        API->>DB1: PENDING to COMPLETED or FAILED
    else MEDIUM
        API->>DB1: PENDING to ON_HOLD
    else HIGH
        API->>DB1: PENDING to REJECTED
    end
    API->>DB1: insert outbox_event (PaymentStatusChanged), COMMIT
    C->>API: GET /api/v1/payments/{id}/status
    API-->>C: COMPLETED
```

The client gets `201` with `PENDING` and polls the status endpoint. That's the honest behaviour of an asynchronous design. A webhook or Server-Sent Events push would be the next step, and is out of scope.

### 8.4 Outbox details

- **The relay** is a `@Scheduled` job in each service. It selects up to N unpublished rows ordered by `id`, locked with `FOR UPDATE SKIP LOCKED` so that two app instances never send the same batch. It sends each row and waits for the broker's acknowledgement, then sets `published_at`.
- **Failure cases:**
  - Crash after sending, before marking: the row is sent again later. That's a duplicate, which consumers handle.
  - Kafka down: rows pile up, nothing is lost, and the `outbox_pending` gauge rises.
- **Ordering:** rows for the same key are sent in `id` order by a single relay thread. That's enough here. We'll note the limits honestly: a send failure mid-batch stops that batch, so no later row for the same key jumps ahead.
- **Cleanup:** published rows older than 7 days are deleted by a nightly job.
- **Production alternative:** change data capture with Debezium, which reads the Postgres WAL and removes the polling. It's more moving parts, so we name it rather than build it.

### 8.5 Consumers: duplicates, retries and dead letters

- **Idempotency:** the first statement in the consumer's transaction inserts `eventId` into `processed_events` (the primary key). A duplicate violates the key, and we log it and acknowledge without doing anything else. The business write and the dedupe record commit together, so they can't disagree. Unique constraints (`fraud_assessments.transaction_id`) and the state-machine guard are second and third lines of defence.
- **Offsets:** manual acknowledgement after the DB commit (`AckMode.RECORD`). If the process dies after the commit but before the ack, the event is redelivered, and the dedupe check makes that harmless.
- **Retries:** Spring Kafka's `DefaultErrorHandler` with exponential backoff (1 s, 2 s, 4 s; 3 attempts) for transient errors such as a DB timeout. These are *blocking* retries on purpose: non-blocking retry topics (`@RetryableTopic`) would let later events for the same payer overtake a failing one, which breaks the ordering the partition key gives us.
- **Non-retryable** errors (bad JSON, unknown event version, validation failure) skip the retries and go straight to the DLT. Retrying them would never succeed.
- **DLT:** `DeadLetterPublishingRecoverer` copies the record, with headers holding the exception and original offset, to `<topic>.DLT`. We log it at ERROR and count it in a metric. A small admin endpoint to replay a DLT record is a stretch goal.
- **Producer settings:** `acks=all`, `enable.idempotence=true` (which stops the broker storing a retried send twice). Neither replaces consumer idempotency.

### 8.6 Delivery guarantees, in one paragraph you can say out loud

Kafka gives us at-least-once delivery if we commit offsets after processing. At-most-once would mean committing before processing and losing messages on a crash. Exactly-once in Kafka's sense (idempotent producer plus transactions) only covers reading from Kafka and writing to Kafka. As soon as a consumer writes to a database, a crash between the DB commit and the offset commit causes a redelivery. So the practical target is effectively-once processing: at-least-once delivery, plus consumers that recognise and skip work they've already done.

---

## 9. Fraud rules (v1)

Every rule is a class implementing one interface. It returns either nothing or a hit with points and a detail map. Score = the sum of points, capped at 100. LOW < 30 ≤ MEDIUM < 70 ≤ HIGH. All thresholds live in `application.yml`, not in code, and the rule-set version is bumped when they change.

| Code | Fires when | Points | Data used |
| --- | --- | --- | --- |
| `HIGH_AMOUNT` | amount > per-currency threshold (for example ₹50,000 / $1,000 / €1,000) | 30 | the event |
| `VELOCITY` | > 5 payments by this payer in the last 10 min | 35 | payment_snapshots |
| `REPEATED_FAILURES` | ≥ 3 FAILED or REJECTED by this payer in the last 30 min | 35 | payment_snapshots |
| `AMOUNT_SPIKE` | amount > 5× the payer's 30-day average (needs at least 5 prior payments) | 25 | payment_snapshots |
| `NEW_MERCHANT_HIGH_AMOUNT` | first payment to this merchant and amount > 50% of the HIGH_AMOUNT threshold | 15 | payment_snapshots |
| `HIGH_RISK_MCC` | merchant category in a configured list (for example 7995, gambling) | 20 | the event |
| `COUNTRY_MISMATCH` | payment country differs from the payer's registered country | 20 | the event (payer country is included) |

Two worked examples (use these as test cases in Phase 5):

- ₹62,000 to a new merchant, payer has history, same country: HIGH_AMOUNT 30 + NEW_MERCHANT_HIGH_AMOUNT 15 = 45, which is **MEDIUM** and goes on hold.
- The 7th payment in 10 minutes, from abroad: VELOCITY 35 + COUNTRY_MISMATCH 20 = 55 (MEDIUM). If it also follows 3 failures: + 35 = 90, which is **HIGH** and rejected.

Points are additive on purpose. One weak signal alone never rejects a payment, and stacked signals do. Being able to walk through this arithmetic in an interview is the point.

---

## 10. GenAI and RAG architecture

### 10.1 What the assistant may and may not do

| Allowed | Not allowed |
| --- | --- |
| Read retrieved doc chunks | Approve, reject or change any payment |
| Read one transaction's stored facts (only if the caller may see that transaction) | Call tools that write data (it has no tools at all in v1) |
| Say "I don't have that information" | Guess at fraud rules or invent transaction details |

### 10.2 Ingestion

```mermaid
flowchart LR
    md["knowledge/*.md<br/>payment workflow, fraud rules,<br/>API guide, architecture, glossary"]
    hash{"content hash<br/>changed?"}
    chunk["split by headings,<br/>~400 tokens, 50 overlap"]
    embed["EmbeddingClient<br/>(batch)"]
    store[("knowledge_documents<br/>knowledge_chunks + HNSW")]

    md --> hash
    hash -->|no| skip["skip"]
    hash -->|yes| chunk --> embed --> store
```

- The source docs are markdown files in the repo (`knowledge/`), version-controlled and reviewed like code. Writing them is part of Phase 7. They're also useful documentation for the project itself.
- Ingestion runs on startup (only changed files, using the hash) and through `POST /api/v1/ai/documents/reindex` (admin only).
- We split on markdown headings first, then by size, so a chunk rarely cuts a rule definition in half. Each chunk gets its heading path prepended (for example "Fraud rules > VELOCITY"), which noticeably improves retrieval for short chunks.
- `embedding_model` is stored per chunk. If you switch embedding providers, a reindex replaces every chunk. Vectors from different models must never be compared with each other.

### 10.3 `POST /api/v1/ai/ask`

1. Embed the question.
2. Retrieve the top 5 chunks by cosine similarity, dropping anything below a minimum score (tuned in Phase 7).
3. If nothing passes, return a fixed "not covered by the documentation" answer without calling the LLM. That's cheaper and can't hallucinate.
4. Build the prompt. The system prompt holds role, rules and the answer format. The user turn holds the retrieved chunks inside `<doc source="...">` tags, then the question.
5. Call the LLM. Return the answer, its source titles, and the conversation ID. Store the turn in `ai_messages` with token counts.

### 10.4 `POST /api/v1/ai/explain-transaction`

1. Load the payment, its status history and `risk_reasons` through the payment module's service. This applies the same access check as `GET /payments/{id}`: a customer can only see their own payments.
2. Retrieve the docs for exactly the rules that fired (by rule code), plus the lifecycle doc.
3. Prompt: "Explain this outcome using only these facts and these rule descriptions." The facts go in as a structured block.
4. The response quotes the stored score and level. The LLM is not asked to work them out.

The key point: the facts come from our database, not from the model. The model's only job is to turn them into readable language. That's why it can't contradict the actual decision.

### 10.5 Guardrails worth talking about

- **Prompt injection through data.** `description` is free text that a customer typed, and it ends up in a prompt. It's wrapped in a clearly labelled data tag, and the system prompt says to treat tag contents as data. The real protection, though, is that the model has no tools and no write access. The worst a malicious description can do is distort one explanation, which the stored facts shown next to it would contradict.
- **Access control happens before retrieval.** Transaction facts are loaded through the normal authorization path, never through vector search. The knowledge base contains only platform docs, never customer data.
- **Refusals and failures.** The client checks the model's stop reason. A refusal, a timeout, or a missing key gives a clear 503 "assistant unavailable" response. The payment flow is completely unaffected by the assistant being down.
- **Cost.** `max_tokens` is capped per endpoint, and token counts are logged per call. The system prompt stays byte-for-byte stable, so provider-side prompt caching can work.

### 10.6 Providers and keys

| Setting | Values | Default |
| --- | --- | --- |
| `payguard.ai.chat.provider` | `anthropic`, `stub` | `stub` if no key is set |
| `payguard.ai.chat.model` | any model ID | `claude-opus-5-5` |
| `payguard.ai.embedding.provider` | `voyage`, `ollama`, `stub` | `stub` |

When the app runs in Docker, the Anthropic key comes from `ANTHROPIC_API_KEY` in your untracked `.env`. We'll go through key setup when we reach Phase 7. The stub embedding provider returns deterministic hash-based vectors, so tests can exercise the full retrieval path without any network calls.

### 10.7 Measuring it, so the resume bullet is true

A small evaluation set of about 20 questions, each with the doc that should answer it. A test reports retrieval hit@5: whether the right doc is in the top 5. That's a number we can put in the README without exaggerating. Answer quality is checked by reading a sample. We don't claim an automated quality score.

---

## 11. Security overview

- **Roles.** `CUSTOMER` creates payments and sees only their own payments and explanations. `ANALYST` reads all transactions, uses the fraud APIs, and reviews on-hold payments. `ADMIN` has everything, plus document reindexing. Rules are enforced with `@PreAuthorize`, plus an ownership check in the service layer. URL rules alone don't stop customer A from reading customer B's payment, so the service has to check.
- **Passwords** are hashed with BCrypt (cost 12). Login returns a JWT that's valid for 30 minutes. Refresh tokens are out of scope, and we'll say so.
- **Why HS256 for now:** one secret and no key infrastructure. The weakness is that every service holding the secret can also *issue* tokens. The fix is RS256, where only the API holds the private key and the fraud service fetches the public key from a JWKS endpoint. That's a good follow-up question to have an answer ready for.
- **Validation:** Jakarta Bean Validation on all request DTOs. Amounts and currencies are checked. The payment-method token must match `^pm_test_[a-z_]+$`, and a separate check rejects any 13–19 digit run, so a real card number can't be stored even by mistake.
- **Errors** give generic messages for 401, 403 and 500. Details go to the logs with the correlation ID, which is also returned to the client so a support person could find them.
- **Secrets:** none in the repo. `.env.example` is committed, and `.env` is gitignored.

---

## 12. Observability

- Actuator: `health` (with Kafka and DB indicators), `info`, `prometheus`.
- Custom metrics: `payguard_payments_created_total`, `payguard_payment_decisions_total{outcome}`, `payguard_fraud_assessments_total{level}`, `payguard_outbox_pending`, `payguard_dlt_messages_total`, `payguard_ai_tokens_total{direction}`, and a timer from payment creation to final decision.
- Logging: Spring Boot's built-in structured JSON logs (ECS format) to stdout. The correlation ID is taken from `X-Correlation-Id` or generated, put in the MDC, copied into Kafka headers by the relay, and restored by consumers. One ID then follows a payment through both services.
- Prometheus and Grafana run in the compose file behind a profile (`docker compose --profile monitoring up`), so they don't slow down the normal start. One dashboard: request rate, decisions by outcome, outbox lag, and DLT count.

---

## 13. API surface

All paths are under `/api/v1`. The brief's endpoints are unchanged. The three additions are marked *.

| Method | Path | Service | Roles | Notes |
| --- | --- | --- | --- | --- |
| POST | `/auth/register` * | api | public | creates a CUSTOMER |
| POST | `/auth/login` * | api | public | returns a JWT |
| POST | `/payments` | api | CUSTOMER | `Idempotency-Key` header is required. 201 for a new payment, 200 for a replay, 409 if a request with that key is still in progress, 422 if the key was reused with a different body. |
| GET | `/payments/{transactionId}` | api | owner, ANALYST, ADMIN | a non-owner gets 404, not 403, so payment IDs can't be probed |
| GET | `/payments` | api | CUSTOMER (own) | paged |
| GET | `/payments/{transactionId}/status` | api | owner, ANALYST, ADMIN | lightweight, for polling |
| GET | `/transactions` | api | ANALYST, ADMIN | filters: status, riskLevel, merchantId, from, to. Paged and sortable. Page size capped at 100. |
| GET | `/transactions/{transactionId}` | api | ANALYST, ADMIN | payment + timeline + risk reasons |
| GET | `/transactions/summary` | api | ANALYST, ADMIN | counts and totals by status and currency over a date range |
| POST | `/transactions/{transactionId}/review` * | api | ANALYST | `{decision: APPROVE or REJECT, note}`. ON_HOLD only. 409 on a concurrent review. |
| GET | `/fraud/{transactionId}` | fraud | ANALYST, ADMIN | assessment + rule hits |
| GET | `/fraud/high-risk` | fraud | ANALYST, ADMIN | paged, newest first |
| GET | `/fraud/summary` | fraud | ANALYST, ADMIN | counts by level, top rules, over a date range |
| POST | `/ai/ask` | api | any authenticated user | `{question, conversationId?}` |
| POST | `/ai/explain-transaction` | api | owner, ANALYST, ADMIN | `{transactionId}` |
| POST | `/ai/documents/reindex` * | api | ADMIN | |

That's four additions (`/auth/*` counted as one), each needed to make the brief's endpoints usable: you can't have JWT without login, or MEDIUM risk without a review action.

Pagination uses offset paging (`page`, `size`, `sort`) because Swagger users expect it. Keyset (cursor) pagination is the answer to "what happens at page 50,000", and we'll mention it rather than build it.

---

## 14. Repository layout (planned)

```
payguard/
├── pom.xml                  parent POM: versions, plugins, modules
├── payguard-events/         shared event records + envelope
├── payguard-api/            Spring Boot app :8080
│   └── src/main/java/.../api/
│       ├── auth/
│       ├── payment/
│       ├── transaction/
│       ├── assistant/
│       └── common/
├── fraud-service/           Spring Boot app :8082
├── knowledge/               markdown docs the assistant indexes
├── docs/                    this file, ADRs, diagrams, interview notes
├── compose.yaml
├── .env.example
└── README.md
```

Packages are by feature (`payment/`), not by layer (`controllers/`, `services/`). Everything about payments sits together, and the module boundaries in section 5 can actually be seen in the code.

---

## 15. Roadmap

Tests are written in every phase, alongside the code they cover. Phase 9 is for the cross-cutting integration tests and filling gaps, not for writing all tests at the end.

Security is Phase 8, as the brief orders it. To avoid rewriting controllers then, Phases 3–7 get the current user through a small `CurrentUser` interface, which returns a seeded demo user until Phase 8 swaps in the JWT-based one.

| Phase | Deliverable | Done when | Size |
| --- | --- | --- | --- |
| 1 | This design | You've reviewed it and the open questions in section 17 are answered | done |
| 2 | Maven multi-module skeleton, compose with Postgres and Kafka, Flyway V1 for both schemas, entities and repositories, seed data | `docker compose up` gives healthy Postgres and Kafka. Both apps start and migrate. Repository tests pass against Testcontainers. | M · 5–8 h |
| 3 | Payment API: create, get, list and status; validation; idempotency; Problem Details; Swagger | A duplicate POST returns the same body. Bad input gets a clear 400. Swagger works. Unit and slice tests pass. | L · 10–14 h |
| 4 | Outbox, relay, the shared events module, the consumer skeleton in fraud-service, error handling and DLT | An event reaches the fraud service. Killing Kafka loses nothing. A poison message ends up in the DLT. Duplicates are ignored. | L · 10–14 h |
| 5 | Rule engine, the seven rules, assessments, the fraud API, publishing results, and the API applying decisions | The worked examples in section 9 pass as tests. A payment moves to its final state on its own. | M · 8–10 h |
| 6 | Transaction queries, filters, summaries, analyst review, optimistic locking | Filters are correct on seeded data. The concurrent-review test produces one 409. EXPLAIN plans use the indexes. | M · 6–8 h |
| 7 | Knowledge docs, ingestion, pgvector search, ask, explain, providers, the eval set | Hit@5 is measured. Explanations quote stored facts. Everything works with the stub and with a real key. | L · 12–16 h |
| 8 | Register, login, JWT, roles, ownership checks, both services validating tokens | Each role-by-endpoint test passes, including "customer A can't see customer B". | M · 6–8 h |
| 9 | Testcontainers end-to-end flow, ArchUnit rules, coverage report, test write-up | `mvn verify` is green from a clean clone. | M · 6–10 h |
| 10 | Dockerfiles, the full compose file, the monitoring profile, README, diagrams, screenshots, a load-test number | A fresh clone plus `.env` plus `docker compose up` gives a working demo in a few minutes. | M · 8–10 h |

Realistic total: **about 75–100 focused hours.** If you need to cut scope, cut Grafana and the DLT replay endpoint first. Don't cut the outbox, idempotency or tests, because those are what make this more than a CRUD demo.

Suggested commit rhythm: one commit per working step, not per phase. For example, "Add payments table and Flyway V1", "Reject reused idempotency key with different body", "Publish PaymentCreated through outbox relay". Write the messages yourself, in your own words.

---

## 16. Where this gets hard

| Challenge | Why it bites | Plan |
| --- | --- | --- |
| Getting idempotency right under concurrency | Two identical requests arriving at the same millisecond. Checking with `SELECT` first is a race. | Let the unique constraint decide, and test it with two threads. |
| Outbox relay correctness | It's easy to get duplicates, out-of-order sends, or two relays sending the same row | `SKIP LOCKED`, ordered by id, and duplicates are acceptable by design (D6) |
| Testing async flows | Assertions run before the event arrives, so tests are flaky | Awaitility with a timeout, never `Thread.sleep` |
| Testcontainers on Windows | Docker Desktop must be running. First pulls are slow. Sometimes needs `TESTCONTAINERS_RYUK_DISABLED` | We'll cover it in Phase 2. Your Docker 29 install is recent, which helps. |
| Kafka config noise | Serializers, trusted packages, consumer groups, listener ports inside vs outside Docker | We use one documented config class per service, and explain the two listener addresses in compose. |
| RAG quality | Bad chunking or a loose similarity threshold give confident wrong answers | Heading-aware chunks, a score cutoff, the eval set, and a fixed "not covered" answer |
| Scope creep | It's tempting to add a frontend, refunds, an ML model, a gateway... | Section 2.3 is the list of things we don't do |
| Explaining it all | The interview is about understanding, not the repo | The interview notes are kept up to date in every phase |

---

## 17. Open questions for you

Answer these before Phase 2:

1. **JDK:** OK to install JDK 21 (for example Temurin 21) and use it for this project? Your machine currently has 17. Staying on 17 also works. We'd lose only a few language features.
2. **Two services (D1):** happy with `payguard-api` + `fraud-service`, or do you want the transaction module as a third service?
3. **AI providers:** do you have, or want, an Anthropic API key for the chat side? For embeddings, Voyage (hosted, needs a key) or Ollama (local, free, a ~700 MB model download)? Either way, everything works on the stub until Phase 7.
4. **Git:** settled. This folder is its own repository on `main`, linked to `github.com/S1dSharma04/PayGuard-AI`. Separately, your home folder (`C:\Users\sharm`) is also a git repository, with files already staged in it. Check whether you meant that, because it's an easy way to push personal files by accident.
