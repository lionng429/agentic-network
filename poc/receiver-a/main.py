"""
ASEP POC — Receiver A
======================
AU electronics retailer (TechShop AU), powered by Stripe.
Responds to product search requests that accept AUD or USD payment.

Startup
-------
1. Register capability record with Registry (POST /register)
2. Connect to NATS and subscribe to capability subject
3. For each incoming Request Signal:
   - Evaluate constraints (self-selection)
   - Respond to the reply inbox if constraints are satisfied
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
    format="%(asctime)s [receiver-a] %(levelname)s %(message)s",
)

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
REGISTRY_URL = os.getenv("REGISTRY_URL", "http://localhost:8080")

AGENT_ID = "receiver-a"
CAPABILITY_SUBJECTS = ["io.asep.shopping.catalog"]
DESCRIPTION = "AU electronics retailer — Stripe, AUD/USD pricing"

# What this receiver can actually deliver
SUPPORTED_CURRENCIES = {"AUD", "USD"}
OFFER_PRICE_AUD = 18500         # cents (185 AUD)
OFFER_DELIVERY = "2-day delivery to metro areas in Australia"


async def register(client: httpx.AsyncClient) -> None:
    """Push capability record to Registry. Retries until Registry is ready."""
    record = {
        "agent_id": AGENT_ID,
        "capability_subjects": CAPABILITY_SUBJECTS,
        "description": DESCRIPTION,
    }
    while True:
        try:
            resp = await client.post(f"{REGISTRY_URL}/register", json=record, timeout=5)
            resp.raise_for_status()
            logging.info("registered with registry — subjects=%s", CAPABILITY_SUBJECTS)
            return
        except Exception as exc:
            logging.warning("registry not ready (%s) — retrying in 1s", exc)
            await asyncio.sleep(1)


async def handle_request(msg) -> None:
    """
    Callback invoked for every Request Signal received on the subscribed subject.

    Self-selection logic:
    - Parse the signal
    - Check whether our supported currencies satisfy the request constraints
    - Respond with an offer if yes; log and skip if no
    """
    try:
        signal = json.loads(msg.data.decode())
    except json.JSONDecodeError:
        logging.warning("received non-JSON message — ignoring")
        return

    signal_id = signal.get("signal_id", "<unknown>")
    logging.info("received request %s | intent: %s", signal_id, signal.get("intent", ""))

    # Self-selection: check currency constraints
    requested_currencies = set(signal.get("constraints", {}).get("currency", []))
    if requested_currencies and requested_currencies.isdisjoint(SUPPORTED_CURRENCIES):
        logging.info("self-select OUT — currency mismatch (requested=%s, supported=%s)",
                     requested_currencies, SUPPORTED_CURRENCIES)
        return

    if not msg.reply:
        logging.warning("signal has no reply_to — cannot respond")
        return

    # Build and send Response Signal
    response = {
        "signal_id": str(uuid4()),
        "type": "response",
        "in_reply_to": signal_id,
        "receiver_id": AGENT_ID,
        "offer": {
            "description": f"Sony WH-1000XM5 — noise-cancelling, 30h battery, {OFFER_DELIVERY}",
            "price": OFFER_PRICE_AUD,
            "currency": "AUD",
        },
        "freshness_hint": "stock_level",
        "responded_at": datetime.now(timezone.utc).isoformat(),
    }
    await msg.respond(json.dumps(response).encode())
    logging.info("responded to %s → inbox %s", signal_id, msg.reply)


async def main() -> None:
    async with httpx.AsyncClient() as client:
        await register(client)

    nc = await nats.connect(NATS_URL)
    logging.info("connected to NATS at %s", NATS_URL)

    for subject in CAPABILITY_SUBJECTS:
        await nc.subscribe(subject, cb=handle_request)
        logging.info("subscribed to subject: %s", subject)

    logging.info("receiver-a ready — waiting for signals")
    await asyncio.sleep(float("inf"))


if __name__ == "__main__":
    asyncio.run(main())
