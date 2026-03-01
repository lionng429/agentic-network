"""
ASEP POC — Capability Registry
================================
In-memory HTTP service that stores capability records submitted by Receivers
and answers routing queries from Requesters.

Endpoints
---------
POST /register                         Receiver submits its capability record directly
POST /register/ucp                     Registry fetches /.well-known/ucp from a URL
                                       and derives ASEP capability subjects from it
GET  /resolve?capability=<subject>     Requester resolves intent → NATS subjects
GET  /agents                           List all registered agents (debug)
GET  /health                           Liveness check

UCP Manifest Shape (/.well-known/ucp)
--------------------------------------
The registry expects the manifest at the given URL to follow this schema:

  {
    "agent_id": "zalando",                      # unique identifier
    "description": "Zalando EU/US marketplace",  # human-readable
    "capabilities": [
      {
        "type": "checkout",                      # maps to ASEP subject segment
        "jurisdictions": ["EU", "US"]            # maps to ASEP subject segment
      },
      {
        "type": "returns",
        "jurisdictions": ["EU"]
      }
    ]
  }

ASEP Subject Derivation
------------------------
Each (type, jurisdiction) pair maps to one ASEP subject:
  type=checkout + jurisdiction=EU  →  asep.commerce.checkout.eu
  type=returns  + jurisdiction=EU  →  asep.commerce.returns.eu
  type=checkout + jurisdiction=US  →  asep.commerce.checkout.us
"""
import json
import logging
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

import httpx

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [registry] %(levelname)s %(message)s",
)

# Primary store:    agent_id  → capability record
agents: dict[str, dict] = {}

# Inverted index:   subject   → set of agent_ids
# Kept in sync with `agents` on every registration.
# Enables O(1) exact-match resolution and O(unique_subjects) prefix resolution,
# vs the naive O(agents × subjects_per_agent) full scan.
subject_index: dict[str, set[str]] = {}


def _subject_prefix_match(registered: str, requested: str) -> bool:
    """
    Returns True if `registered` is a segment-aligned prefix of `requested`.

    Segment-aligned means the match boundary must fall on a dot separator,
    preventing partial-token false positives.

      registered                   requested                      result
      ─────────────────────────    ────────────────────────────   ──────
      asep.commerce.checkout.eu    asep.commerce.checkout.eu      True   (exact)
      asep.commerce.checkout       asep.commerce.checkout.eu      True   (prefix)
      asep.commerce.check          asep.commerce.checkout.eu      False  (partial token)
      asep.commerce.checkout.us    asep.commerce.checkout.eu      False  (different leaf)
    """
    clean = registered.rstrip(".*")        # strip trailing wildcard if present
    if clean == requested:
        return True
    reg_parts = clean.split(".")
    req_parts = requested.split(".")
    if len(reg_parts) > len(req_parts):
        return False
    return req_parts[: len(reg_parts)] == reg_parts


def _update_index(agent_id: str, new_subjects: list[str],
                  old_subjects: list[str] | None = None) -> None:
    """
    Maintain the inverted subject_index when an agent registers or re-registers.

    1. Remove agent_id from any subjects it previously held (handles re-registration
       where the subject list may have changed).
    2. Add agent_id to every subject in new_subjects.
    """
    # Remove from old subjects
    for subj in (old_subjects or []):
        if subj in subject_index:
            subject_index[subj].discard(agent_id)
            if not subject_index[subj]:          # prune empty sets
                del subject_index[subj]

    # Add to new subjects
    for subj in new_subjects:
        subject_index.setdefault(subj, set()).add(agent_id)


def ucp_subjects_from_manifest(manifest: dict) -> list[str]:
    """
    Derive ASEP capability subjects from a UCP manifest.

    Each capability entry with a type and list of jurisdictions produces one
    ASEP subject per jurisdiction:
      type=checkout + jurisdiction=EU  →  asep.commerce.checkout.eu
    """
    subjects: list[str] = []
    for cap in manifest.get("capabilities", []):
        cap_type = cap.get("type", "").lower().strip()
        for jurisdiction in cap.get("jurisdictions", []):
            jur = jurisdiction.lower().strip()
            if cap_type and jur:
                subjects.append(f"asep.commerce.{cap_type}.{jur}")
    return sorted(set(subjects))


def fetch_ucp_manifest(url: str) -> dict:
    """
    Fetch and parse the /.well-known/ucp manifest from the given base URL.
    Raises httpx.HTTPError or json.JSONDecodeError on failure.
    """
    base = url.rstrip("/")
    ucp_url = f"{base}/.well-known/ucp"
    logging.info("fetching UCP manifest from %s", ucp_url)
    response = httpx.get(ucp_url, timeout=10, follow_redirects=True)
    response.raise_for_status()
    return response.json()


def resolve_subjects(capability: str) -> tuple[list[str], int]:
    """
    Resolve a requested capability to a set of matching registered subjects
    and count of agents behind them.

    Algorithm — inverted index with two passes:

    Pass 1 — O(1) exact match:
      Direct lookup in subject_index. If the requested capability is registered
      as a subject verbatim, retrieve its agent set immediately.

    Pass 2 — O(unique subjects) prefix match:
      Iterate subject_index keys (unique registered subjects only — not all agents)
      and include any subject that is a segment-aligned prefix of the requested
      capability.  E.g. a receiver registered on `asep.commerce.checkout` matches
      a request for `asep.commerce.checkout.eu`.

    Total complexity: O(1) for exact-only + O(U) for prefix, where U = number of
    unique subjects across all agents — far smaller than A×S (naive full scan).
    """
    matched: dict[str, set[str]] = {}   # subject → agent_ids

    # Pass 1: exact match — O(1)
    if capability in subject_index:
        matched[capability] = set(subject_index[capability])

    # Pass 2: prefix match — O(unique subjects)
    for registered_subj, agent_ids in subject_index.items():
        if registered_subj == capability:
            continue                            # already handled in pass 1
        if _subject_prefix_match(registered_subj, capability):
            matched.setdefault(registered_subj, set()).update(agent_ids)

    matched_subjects = sorted(matched.keys())
    all_agent_ids = {aid for ids in matched.values() for aid in ids}
    return matched_subjects, len(all_agent_ids)


class RegistryHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:  # silence default access log
        pass

    def send_json(self, code: int, data: dict) -> None:
        body = json.dumps(data, indent=2).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ── GET ──────────────────────────────────────────────────────────────────

    def do_GET(self) -> None:
        parsed = urlparse(self.path)

        if parsed.path == "/health":
            self.send_json(200, {"status": "ok", "agent_count": len(agents)})

        elif parsed.path == "/agents":
            self.send_json(200, {"agents": list(agents.values())})

        elif parsed.path == "/resolve":
            params = parse_qs(parsed.query)
            capability = params.get("capability", [None])[0]
            if not capability:
                self.send_json(400, {"error": "capability query param required"})
                return
            matched_subjects, agent_count = resolve_subjects(capability)
            logging.info("resolve %-40s → %d subject(s), %d agent(s)",
                         capability, len(matched_subjects), agent_count)
            self.send_json(200, {
                "capability": capability,
                "matched_subjects": matched_subjects,
                "agent_count": agent_count,
            })

        else:
            self.send_json(404, {"error": "not found"})

    # ── POST ─────────────────────────────────────────────────────────────────

    def do_POST(self) -> None:
        if self.path == "/register":
            self._handle_direct_register()
        elif self.path == "/register/ucp":
            self._handle_ucp_register()
        else:
            self.send_json(404, {"error": "not found"})

    def _read_json_body(self) -> dict | None:
        length = int(self.headers.get("Content-Length", 0))
        try:
            return json.loads(self.rfile.read(length))
        except json.JSONDecodeError:
            self.send_json(400, {"error": "invalid JSON"})
            return None

    def _handle_direct_register(self) -> None:
        """POST /register — agent pushes its own capability record."""
        record = self._read_json_body()
        if record is None:
            return

        agent_id = record.get("agent_id")
        if not agent_id:
            self.send_json(400, {"error": "agent_id required"})
            return

        old_subjects = agents.get(agent_id, {}).get("capability_subjects", [])
        record["registered_at"] = datetime.now(timezone.utc).isoformat()
        record["registration_source"] = "direct"
        agents[agent_id] = record
        _update_index(agent_id, record.get("capability_subjects", []), old_subjects)
        logging.info("registered %-15s source=direct  subjects=%s",
                     agent_id, record.get("capability_subjects", []))
        self.send_json(201, {"registered": agent_id, "source": "direct"})

    def _handle_ucp_register(self) -> None:
        """
        POST /register/ucp — fetch /.well-known/ucp from the given URL,
        derive ASEP subjects from the manifest, and register the agent.

        Request body:
          { "url": "https://shop.example.com" }
        """
        body = self._read_json_body()
        if body is None:
            return

        url = body.get("url", "").strip()
        if not url:
            self.send_json(400, {"error": "url required"})
            return

        try:
            manifest = fetch_ucp_manifest(url)
        except Exception as exc:
            logging.warning("failed to fetch UCP manifest from %s: %s", url, exc)
            self.send_json(502, {"error": f"could not fetch /.well-known/ucp: {exc}"})
            return

        agent_id = manifest.get("agent_id")
        if not agent_id:
            self.send_json(422, {"error": "manifest missing agent_id"})
            return

        subjects = ucp_subjects_from_manifest(manifest)
        if not subjects:
            self.send_json(422, {"error": "manifest produced no ASEP subjects — check capabilities[].type and jurisdictions"})
            return

        record = {
            "agent_id": agent_id,
            "description": manifest.get("description", ""),
            "capability_subjects": subjects,
            "ucp_source_url": url,
            "ucp_manifest": manifest,
            "registered_at": datetime.now(timezone.utc).isoformat(),
            "registration_source": "ucp",
        }
        old_subjects = agents.get(agent_id, {}).get("capability_subjects", [])
        agents[agent_id] = record
        _update_index(agent_id, subjects, old_subjects)
        logging.info("registered %-15s source=ucp     subjects=%s", agent_id, subjects)
        self.send_json(201, {
            "registered": agent_id,
            "source": "ucp",
            "capability_subjects": subjects,
        })


if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 8080), RegistryHandler)
    logging.info("Registry listening on :8080")
    server.serve_forever()
