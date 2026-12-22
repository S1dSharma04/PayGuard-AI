# Interview prep notes

These notes grow phase by phase. Each topic gets a basic explanation, the technical version, where it shows up in the real world, why we picked it, the alternatives, and likely questions with answers.

Read the sample answers, then close this file and say them in your own words. If you can't explain something without looking, that's the thing to revisit, not to memorize.

Phase 1 covers the design-level topics. Code-level topics (Spring DI, JPA, JWT internals, Kafka config, embeddings in practice) are added when we build them.

---

## 1. Modular monolith vs microservices

**Basic.** A monolith is one deployable app. Microservices are several small apps that talk over the network. A modular monolith is one app whose code is split into strict modules, so it could be split later.

**Technical.** The real costs of microservices are network calls that can fail, no shared transactions across services, eventual consistency, more deployments, and harder debugging. You pay those costs to get independent deployment and scaling, and team autonomy.

**In PayGuard.** Two services. `fraud-service` is separate because its workload is different (consume, score, publish), and an outage there shouldn't stop payments being accepted. Payments, transactions and the assistant share one app, because splitting them would add network hops with nothing gained.

**Alternatives.** A pure monolith (simpler, but there'd be no Kafka story across services), or one service per feature (a lot of overhead for one developer).

**Likely questions**

- *Why not make everything a microservice?*
  "Each split costs us a network boundary and loses database transactions across it. I only split where there's a real reason: fraud scoring has its own failure mode and scaling profile. Inside the API, the modules are separated by package rules, so splitting later is mechanical."
- *How do your two services share data?*
  "They don't share tables. Each owns a schema and has a DB user that can only access that schema. Data crosses the boundary only as Kafka events. The fraud service builds its own local copy of payment activity from those events."
- *Follow-up: isn't the fraud service's copy stale?*
  "By a few hundred milliseconds, yes. For velocity rules that's acceptable, and events for one payer arrive in order because the partition key is the payer ID."

---

## 2. Idempotency

**Basic.** An operation is idempotent if doing it twice has the same effect as doing it once. For payments, a retried request must never charge twice.

**Technical.** The client sends an `Idempotency-Key` header. The server stores the key with a hash of the request body and the response it gave. On a repeat:

| Situation | Response |
| --- | --- |
| Same key, same body | Replay the stored response |
| Same key, different body | Reject (422) |
| Same key, first request still running | 409 |

Uniqueness is enforced by a database constraint on `(user_id, idempotency_key)`, not by checking first with a `SELECT`.

**Real world.** Stripe's API works exactly this way. Card networks use similar ideas for retried authorizations.

**Why it matters here.** Mobile clients retry on timeouts. If the first request actually succeeded but the response got lost, a retry without idempotency creates a second payment.

**Likely questions**

- *Why not just check whether the key exists, then insert?*
  "Two requests can both run the check before either inserts, and both see 'not found'. The unique constraint makes the database the referee. One insert wins, and the other gets a constraint violation that I turn into a 409 or a replay."
- *Why hash the body?*
  "To catch a client bug where the same key is reused for a different payment. Replaying the old response then would be silently wrong."
- *How long do you keep keys?*
  "24 hours, then a cleanup job deletes them. It's long enough to cover any client retry policy, and keeps the table small."
- *Follow-up: GET is idempotent too, so what does idempotent mean for HTTP methods in general?*
  "GET, PUT and DELETE are defined as idempotent. POST isn't, which is exactly why payment creation needs the key."

---

## 3. The transactional outbox

**Basic.** We need to save a payment and tell other services about it. If we do those as two separate steps, a crash in between makes them disagree.

**Technical.** The dual-write problem: the database and Kafka can't share one transaction. The outbox fixes this by writing the event into an `outbox_events` table in the *same* DB transaction as the payment. A separate relay reads unsent rows, publishes them, and marks them as sent. So either both the payment and its event exist, or neither does.

**The trade-off.** If the relay crashes after sending but before marking, the event is sent twice. So the outbox gives at-least-once delivery, and consumers must deduplicate.

**Alternatives**

- **CDC (Debezium):** reads the database's write-ahead log instead of polling. Lower latency, but another system to run.
- **Listen to yourself:** publish to Kafka first, and have the service consume its own event to write the DB. This reverses the problem and makes reads lag behind.
- **Two-phase commit (XA):** slow, poorly supported by Kafka, and avoided in practice.

**Likely questions**

- *Why not `@Transactional` around the save and the `kafkaTemplate.send()`?*
  "`@Transactional` only covers the database. The send can succeed and the DB commit then fail, or the other way round. Spring doesn't make Kafka part of the DB transaction."
- *What if two app instances run the relay?*
  "The relay selects rows with `FOR UPDATE SKIP LOCKED`, so each instance locks a different set of rows and skips rows another instance is sending."
- *Follow-up: does the outbox preserve ordering?*
  "Per key, yes, if one thread sends rows in id order and stops the batch on a failure. Across keys there's no global order, and we don't need one."

---

## 4. Delivery guarantees in Kafka

**Basic.** A message can be delivered at most once (it might be lost), at least once (it might be duplicated), or exactly once.

**Technical.** Which one you get depends on when the consumer commits its offset:

- Commit before processing: at-most-once.
- Commit after processing: at-least-once.

Kafka's exactly-once semantics (an idempotent producer plus transactions) cover read-process-write *within Kafka*. Once the side effect is a database write, you're back to at-least-once delivery. You get *effectively-once* processing by making the consumer idempotent: store the event ID in the same DB transaction as the business change.

**Likely questions**

- *Does `enable.idempotence=true` give you exactly-once?*
  "It stops the broker storing a duplicate when the producer retries a send. It does nothing about a consumer processing the same message twice after a rebalance or crash."
- *How do you handle a message that always fails?*
  "Retry a few times with backoff, for transient errors. Then send it to a dead-letter topic, so it doesn't block the partition, and alert on it. Errors that can never succeed, such as bad JSON, skip the retries entirely."
- *Why blocking retries instead of retry topics?*
  "Retry topics move the failing message aside, and later messages for the same key carry on. That breaks per-payer ordering, which my velocity rules depend on."

---

## 5. Storing money

**Basic.** Never use `float` or `double` for money. `0.1 + 0.2` isn't `0.3` in binary floating point.

**Technical.** Store integer minor units (paise or cents) as `BIGINT`, with an ISO 4217 currency code. Each currency has its own number of fraction digits: INR and USD have 2, JPY has 0. The API takes a decimal string, so there's no rounding on input, and converts it using the currency's fraction digits.

**Alternatives.** `NUMERIC(19,4)` with `BigDecimal` is also correct and common. The traps are comparing with `equals` (where `1.0 ≠ 1.00`; use `compareTo`) and remembering to set a rounding mode on division.

**Likely question**

- *How would you add currency conversion?*
  "Store the original amount and currency as they were, and record the converted amount, the rate, and the rate's timestamp separately. Never overwrite the original."

---

## 6. RAG in one page (design level)

**Basic.** The LLM doesn't know our system. Before asking it, we look up the relevant parts of our own docs and put them into the prompt, so it answers from those instead of from memory.

**Technical**

- **Indexing:** split docs into chunks, turn each chunk into an embedding (a vector of 1024 numbers whose distance reflects meaning), and store the vectors in pgvector with an HNSW index.
- **Answering:** embed the question, find the nearest chunks by cosine similarity, drop weak matches, and send the rest with the question to the LLM. Sources are returned with the answer.

**Why RAG and not fine-tuning.** Our docs change. Retrieval picks up an edit at the next reindex, and fine-tuning would need retraining. RAG also lets us cite sources and restrict answers to what's actually written.

**Why pgvector.** It's a few hundred chunks, we already run Postgres, and it's one less system. A dedicated vector database earns its place at millions of vectors or with heavy metadata filtering.

**Likely questions**

- *How do you stop it from making things up?*
  "Three ways. A similarity cutoff, so with no good match the model isn't called at all and we return a fixed answer. A prompt that requires answering only from the given docs. And for transaction explanations, the facts come from the database, not from the model."
- *Can the LLM approve a payment?*
  "No. It has no tools and no write access. Fraud decisions are deterministic rules in the fraud service, and the assistant only reads stored results."
- *What's prompt injection, and is it a risk here?*
  "It's text in the input that tries to override the instructions. The payment description is user text that reaches the prompt, so yes. I wrap it as labelled data. More importantly, because the model can't act, the worst case is one misleading explanation, shown next to the real stored score."
- *Follow-up: how do you know retrieval works?*
  "A set of about 20 questions, each with the doc that should answer it, and a test that measures how often that doc is in the top 5 results."
