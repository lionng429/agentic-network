# ASEP — Proof of Concept

A minimal, runnable demonstration of **ASEP (Agent Signal Exchange Protocol)**: an open, agent-native discovery and signal layer where agents describe what they need, capable agents self-select and respond, and the requesting agent keeps full control over what to do next.

This POC is a concrete experiment, not production infrastructure. It implements the full signal loop end-to-end with real network traffic so you can observe the model working.

→ [Read the full design rationale and concept](../CONCEPT.md)  
→ [Read the blog post](../BLOG_POST_2.md)

---

## What this POC demonstrates

- A **capability registry** that indexes agent manifests and resolves capability subjects
- A **signal fabric** (NATS) that routes Request Signals to subscribed agents
- **Receiver self-selection**: agents check their own constraints and reply only when they can satisfy the request
- A **requester** that broadcasts once, collects structured offers, and makes the final decision itself

What it deliberately omits: TLS auth, spam rate-limiting, capability attestation, federation across multiple NATS clusters, and governance. Those are the next layer of work.

---

## Architecture

```
                        ┌─────────────────────────────────────────────────┐
                        │                Signal Fabric (NATS)             │
                        │          nats://localhost:4222                  │
                        └──────┬──────────────────────────────────────────┘
                               │  io.asep.shopping.catalog
               ┌───────────────┼─────────────────┐
               ▼               ▼                 ▼
         Receiver A       Receiver B        Receiver C
        (AUD / USD)     (AUD / NZD)        (USD only)
        AU Electronics   AU AudioZone      GlobalShop
        Replies ✓        Replies ✓         Self-selects out ✗

                               ▲
                               │ broadcast Request Signal
                       ┌───────┴────────┐
                       │   Requester    │
                       │  (buyer agent) │
                       └───────┬────────┘
                               │ GET /resolve?capability=io.asep.shopping.catalog
                               ▼
                    ┌──────────────────────┐
                    │  Capability Registry  │
                    │  http://localhost:8080│
                    └──────────────────────┘
```

### Components

| Service | Description |
|---|---|
| **NATS** | Signal fabric — routes signals by subject |
| **Registry** | In-memory capability index (Python / HTTP on `8080`) |
| **Receiver A** | AU electronics retailer via Stripe; supports AUD, USD |
| **Receiver B** | AU audio specialist via Adyen; supports AUD, NZD, same-day option |
| **Receiver C** | USD-only retailer (GlobalShop) via PayPal; self-selects out of AUD requests |
| **Requester** | Buyer-side agent; runs the three-phase ASEP flow |

---

## Quick start

**Prerequisites:** Docker and Docker Compose.

```bash
git clone <repo-url>
cd poc
docker compose -f docker-compose.local.yml up --build
```

That's it. All six services start on a single machine using Docker's internal network.

**Expected output** (condensed):

```
[registry]   POST /register receiver-a  → 200
[registry]   POST /register receiver-b  → 200
[registry]   POST /register receiver-c  → 200
[receiver-a] subscribed to io.asep.shopping.catalog
[receiver-b] subscribed to io.asep.shopping.catalog
[receiver-c] subscribed to io.asep.shopping.catalog
[requester]  resolved 1 subject(s) for io.asep.shopping.catalog
[requester]  broadcast Request Signal — window=500ms
[receiver-a] received request — constraints match, responding
[receiver-b] received request — constraints match, responding
[receiver-c] received request — AUD not supported, staying silent
[requester]  collected 2 offer(s):
[requester]    receiver-a — 18500 AUD — Sony WH-1000XM5, 2-day to metro areas in Australia
[requester]    receiver-b — 19900 AUD — Bose QuietComfort 45, same-day to Australia
```

Receiver C logs that it received the signal but chose not to respond. The requester received two competing offers and (in this POC) prints them both — ready for its own selection logic.

---

## How it works

### Phase 1 — Startup

Each receiver registers its capabilities with the registry on startup. The registry stores which domain+agent declared which capability subjects.

```
POST /register
{
  "agent_id": "receiver-a",
  "capability_subjects": ["io.asep.shopping.catalog"],
  "description": "AU electronics retailer — Stripe, AUD/USD pricing"
}
```

The requester waits briefly (`STARTUP_DELAY_S`) so receivers have time to register and subscribe before any signals are sent.

### Phase 2 — Routing resolution

The requester asks the registry which NATS subjects match its capability:

```
GET /resolve?capability=io.asep.shopping.catalog

→ { "matched_subjects": ["io.asep.shopping.catalog"], "agent_count": 3 }
```

No NATS traffic yet — just a cheap HTTP lookup against the in-memory capability index.

### Phase 3 — Signal exchange

The requester opens a private reply inbox on NATS (`_INBOX.<uuid>`), then publishes a **Request Signal** to every resolved subject:

```json
{
  "signal_id": "b72f4...",
  "type": "request",
  "capability": "io.asep.shopping.catalog",
  "intent": "Find wireless noise-cancelling headphones under 200 AUD, ship to Sydney Australia",
  "constraints": { "currency": ["AUD"], "category": "electronics" },
  "broadcast_window_ms": 500,
  "reply_to": "_INBOX.<uuid>"
}
```

Receivers self-select: each checks its own constraints and responds only if it can satisfy the request. A **Response Signal** looks like:

```json
{
  "signal_id": "c91a3...",
  "type": "response",
  "in_reply_to": "b72f4...",
  "receiver_id": "receiver-a",
  "offer": {
    "description": "Sony WH-1000XM5 — noise-cancelling, 30h battery, 2-day to metro areas in Australia",
    "price": 18500,
    "currency": "AUD"
  },
  "freshness_hint": "stock_level"
}
```

The requester collects all responses within 500 ms + 500 ms grace, unsubscribes, and prints every offer. The requester's own code — not the fabric, not the registry — decides which offer to act on.

---

## Registry endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/register` | Register an agent with explicit capability subjects |
| `POST` | `/register/ucp` | Fetch `/.well-known/ucp` from a URL and auto-derive subjects |
| `GET` | `/resolve?capability=<subject>` | Resolve matching subjects and agent count |
| `GET` | `/agents` | Debug view of all registered agents |
| `GET` | `/health` | Health check |

**Subject derivation from a UCP manifest:**

```json
{ "capabilities": [{ "type": "catalog" }] }
```

becomes:

```
io.asep.shopping.catalog
```

---

## Environment variables

All components share the same two env vars:

| Variable | Default | Description |
|---|---|---|
| `NATS_URL` | `nats://localhost:4222` | Address of the NATS signal fabric |
| `REGISTRY_URL` | `http://localhost:8080` | Address of the capability registry |

The requester has one additional variable:

| Variable | Default | Description |
|---|---|---|
| `STARTUP_DELAY_S` | `3` | Seconds to wait before broadcasting; increase for distributed setups |

Copy `.env.example` in any component directory to create a `.env` for local runs outside Docker.

---

## Distributed deployment

Each component has its own `docker-compose.yml` for independent deployment. To run across multiple hosts, start the NATS and registry services first, then configure `NATS_URL` and `REGISTRY_URL` on each receiver and the requester.

```
hosts/
  machine-a  →  nats/docker-compose.yml
  machine-b  →  registry/docker-compose.yml
  machine-c  →  receiver-a/docker-compose.yml  (NATS_URL=..., REGISTRY_URL=...)
  machine-d  →  requester/docker-compose.yml   (NATS_URL=..., REGISTRY_URL=...)
```

---

## Project structure

```
poc/
├── docker-compose.local.yml   # All-in-one local dev setup
├── docker-compose.yml         # Distributed deployment reference
├── nats/
│   └── docker-compose.yml
├── registry/
│   ├── main.py
│   ├── requirements.txt
│   └── Dockerfile
├── receiver-a/                # AU electronics retailer, Stripe (AUD/USD)
├── receiver-b/                # AU audio specialist, Adyen (AUD/NZD, same-day)
├── receiver-c/                # USD-only retailer, PayPal (self-selects out)
└── requester/                 # Buyer-side agent
```

---

## What's next

This POC validates the core loop. The open questions for a production-grade implementation:

- **TLS + authentication** — NATS client certs so only verified agents can subscribe to a subject
- **Capability attestation** — third-party verification that declared capabilities match reality
- **Spam and abuse** — rate limiting, sender reputation, request signing
- **Federation** — multiple registry and fabric operators under a shared protocol
- **Governance** — who can run a registry, what verification is required, dispute processes

