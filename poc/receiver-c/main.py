"""
ASEP POC — Receiver C
======================
USD-only electronics retailer (GlobalShop, PayPal).
Subscribes to the same EU product search subject as A and B, but self-selects OUT
for any request that requires AUD — demonstrating that NATS delivers to all
subscribers, and it is the Receiver's responsibility to decide whether to reply.

This agent never sends a Response Signal in this POC.

Startup
-------
1. Register capability record with Registry (POST /register)
2. Connect to NATS and subscribe to capability subject
3. For each incoming Request Signal: evaluate and log the self-selection decision
"""
import asyncio
import json
import logging
import os

import httpx
import nats

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [receiver-c] %(levelname)s %(message)s",
)

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
REGISTRY_URL = os.getenv("REGISTRY_URL", "http://localhost:8080")

AGENT_ID = "receiver-c"
CAPABILITY_SUBJECTS = ["io.asep.shopping.catalog"]
DESCRIPTION = "Global electronics retailer — PayPal, USD only"

SUPPORTED_CURRENCIES = {"USD"}


async def register(client: httpx.AsyncClient) -> None:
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
    try:
        signal = json.loads(msg.data.decode())
    except json.JSONDecodeError:
        logging.warning("received non-JSON message — ignoring")
        return

    signal_id = signal.get("signal_id", "<unknown>")
    logging.info("received request %s | intent: %s", signal_id, signal.get("intent", ""))

    # Self-selection: this receiver only supports USD
    requested_currencies = set(signal.get("constraints", {}).get("currency", []))
    if requested_currencies and requested_currencies.isdisjoint(SUPPORTED_CURRENCIES):
        logging.info(
            "self-select OUT — currency mismatch "
            "(requested=%s, supported=%s) — not responding",
            requested_currencies,
            SUPPORTED_CURRENCIES,
        )
        return

    # If we get here in a future scenario where USD is accepted, we would respond.
    # For this POC the requester always asks for AUD, so this branch is never reached.
    logging.info("self-select IN — would respond, but no USD branch implemented in POC")


async def main() -> None:
    async with httpx.AsyncClient() as client:
        await register(client)

    nc = await nats.connect(NATS_URL)
    logging.info("connected to NATS at %s", NATS_URL)

    for subject in CAPABILITY_SUBJECTS:
        await nc.subscribe(subject, cb=handle_request)
        logging.info("subscribed to subject: %s", subject)

    logging.info("receiver-c ready — waiting for signals (will self-select out for AUD requests)")
    await asyncio.sleep(float("inf"))


if __name__ == "__main__":
    asyncio.run(main())
