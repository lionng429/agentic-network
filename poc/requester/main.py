"""
ASEP POC — Requester
=====================
Buying-side agent. Executes the full three-phase ASEP flow:

  Phase 1 — Registration (passive): waits for receivers to register
  Phase 2 — Routing Resolution:     GET /resolve → capability subjects
  Phase 3 — Signal Exchange:        broadcast Request Signal → collect responses

Environment Variables
---------------------
NATS_URL          NATS server URL (default: nats://localhost:4222)
REGISTRY_URL      Registry HTTP base URL (default: http://localhost:8080)
STARTUP_DELAY_S   Seconds to wait before starting, so receivers are ready (default: 3)
"""
import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from uuid import uuid4

import httpx
import nats

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [requester] %(levelname)s %(message)s",
)

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
REGISTRY_URL = os.getenv("REGISTRY_URL", "http://localhost:8080")
STARTUP_DELAY_S = float(os.getenv("STARTUP_DELAY_S", "3"))

# Signal parameters
CAPABILITY = "io.asep.shopping.catalog"
INTENT = "Find wireless noise-cancelling headphones under 200 AUD, ship to Sydney Australia"
CONSTRAINTS = {"currency": ["AUD"], "category": "electronics"}
BROADCAST_WINDOW_MS = 500
GRACE_MS = 500


# ── Phase 2: Routing Resolution ───────────────────────────────────────────────

async def resolve_subjects(client: httpx.AsyncClient) -> list[str]:
    """Query Registry to convert a capability intent into a set of NATS subjects."""
    logging.info("── Phase 2: Routing Resolution ──")
    logging.info("  GET /resolve?capability=%s", CAPABILITY)
    resp = await client.get(
        f"{REGISTRY_URL}/resolve",
        params={"capability": CAPABILITY},
        timeout=5,
    )
    resp.raise_for_status()
    result = resp.json()
    logging.info(
        "  → %d subject(s) matched, %d agent(s) registered",
        len(result["matched_subjects"]),
        result["agent_count"],
    )
    for subj in result["matched_subjects"]:
        logging.info("     subject: %s", subj)
    return result["matched_subjects"]


# ── Phase 3: Signal Exchange ──────────────────────────────────────────────────

async def broadcast_and_collect(subjects: list[str]) -> list[dict]:
    """
    Open a NATS inbox, broadcast the Request Signal to all resolved subjects,
    collect Response Signals for the duration of the broadcast window + grace,
    then unsubscribe.
    """
    logging.info("── Phase 3: Signal Exchange ──")

    nc = await nats.connect(NATS_URL)
    logging.info("  connected to NATS at %s", NATS_URL)

    responses: list[dict] = []

    async def on_response(msg) -> None:
        try:
            signal = json.loads(msg.data.decode())
        except json.JSONDecodeError:
            logging.warning("  received non-JSON response — ignoring")
            return
        logging.info(
            "  ← response from %-15s | %s",
            signal.get("receiver_id", "<unknown>"),
            signal.get("offer", {}),
        )
        responses.append(signal)

    # Open reply inbox
    inbox = nc.new_inbox()
    sub = await nc.subscribe(inbox, cb=on_response)
    logging.info("  reply inbox: %s", inbox)

    # Build Request Signal
    signal_id = str(uuid4())
    request_signal = {
        "signal_id": signal_id,
        "type": "request",
        "capability": CAPABILITY,
        "intent": INTENT,
        "constraints": CONSTRAINTS,
        "broadcast_window_ms": BROADCAST_WINDOW_MS,
        "reply_to": inbox,
        "emitted_at": datetime.now(timezone.utc).isoformat(),
    }

    # Broadcast to all resolved subjects
    for subject in subjects:
        await nc.publish(
            subject,
            json.dumps(request_signal).encode(),
            reply=inbox,
        )
        logging.info("  → broadcast to subject: %s (signal_id=%s)", subject, signal_id)

    # Collect for broadcast window + grace period, then unsubscribe
    total_wait_s = (BROADCAST_WINDOW_MS + GRACE_MS) / 1000
    logging.info(
        "  collecting for %dms window + %dms grace = %.1fs total ...",
        BROADCAST_WINDOW_MS,
        GRACE_MS,
        total_wait_s,
    )
    await asyncio.sleep(total_wait_s)
    await sub.unsubscribe()
    await nc.drain()

    return responses


# ── Main ─────────────────────────────────────────────────────────────────────

async def main() -> None:
    # Let receivers register and subscribe before we start
    if STARTUP_DELAY_S > 0:
        logging.info("waiting %.0fs for receivers to register and subscribe ...", STARTUP_DELAY_S)
        await asyncio.sleep(STARTUP_DELAY_S)

    async with httpx.AsyncClient() as client:
        subjects = await resolve_subjects(client)

    if not subjects:
        logging.warning("no agents registered for capability '%s' — aborting", CAPABILITY)
        return

    responses = await broadcast_and_collect(subjects)

    # ── Results ───────────────────────────────────────────────────────────────
    logging.info("")
    logging.info("══════════════════════════════════════════════════")
    logging.info("  RESULTS — collected %d response(s)", len(responses))
    logging.info("══════════════════════════════════════════════════")
    if not responses:
        logging.warning("  no responses received within the broadcast window")
    for i, r in enumerate(responses, 1):
        offer = r.get("offer", {})
        logging.info(
            "  [%d] receiver=%-15s price=%s %s  delivery=%s",
            i,
            r.get("receiver_id", "<unknown>"),
            offer.get("price"),
            offer.get("currency"),
            offer.get("description", ""),
        )
    logging.info("══════════════════════════════════════════════════")


if __name__ == "__main__":
    asyncio.run(main())
