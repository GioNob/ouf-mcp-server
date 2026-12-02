"""Loopback-only Authorization and Gateway fixtures for the D-080 database test."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Event, Lock
from uuid import uuid4

from probe import ISSUE_SUBJECT


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode()


def policy():
    now = datetime.now(timezone.utc)
    capabilities = {
        "ouf.managed-source.preview": "READ",
        "ouf.semantic.search": "READ",
        "ouf.semantic.discovery": "COMMAND",
        "ouf.semantic.discovery.status": "READ",
        "ouf.semantic.discovery.candidates": "READ",
        "ouf.semantic.propose": "COMMAND",
        "ouf.semantic.proposal.read": "READ",
        "ouf.semantic.review.prepare": "COMMAND",
        "ouf.system.status": "READ",
    }
    bundle = {
        "bundleId": "d080", "version": 1, "publishedAt": now.isoformat(),
        "capabilities": [
            {"capabilityId": cap, "operation": op, "requiredScope": cap, "allowedActors": ["HUMAN"]}
            for cap, op in capabilities.items()
        ],
        "grants": [
            {"grantId": cap, "capabilityId": cap, "tenantId": "ci", "subjectId": "analyst",
             "validFrom": now.isoformat(), "validUntil": (now + timedelta(hours=1)).isoformat()}
            for cap in capabilities
        ] + [
            {"grantId": f"{cap}-issue", "capabilityId": cap, "tenantId": "ci", "subjectId": ISSUE_SUBJECT,
             "validFrom": now.isoformat(), "validUntil": (now + timedelta(hours=1)).isoformat()}
            for cap in ("ouf.managed-source.preview", "ouf.semantic.search")
        ],
    }
    return {"bundleId": "d080", "bundleVersion": 1, "activatedAt": now.isoformat(),
            "bundle": bundle, "contentHash": sha256(encode(bundle)).hexdigest()}


class Owner(BaseHTTPRequestHandler):
    bundle = policy()
    # Keep the dispatch counter alive through both changes of MCP process.
    dispatches = {}
    proposal = {"commandKey": None, "revisionId": None, "dispatches": 0, "reads": 0}
    proposal_lock = Lock()
    release_create = Event()

    def reply(self, value, status=200):
        raw = encode(value)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/dispatches":
            self.reply(self.dispatches)
        elif self.path == "/batch-effect":
            with self.proposal_lock:
                self.reply(self.proposal)
        elif self.path == "/bundle" and self.headers.get("Authorization") == "Bearer d080-fixture":
            self.reply(self.bundle)
        else:
            self.send_error(404)

    def do_POST(self):
        delegation = self.headers.get("X-OUF-Delegation", "")
        if (self.headers.get("Authorization") != "Bearer d080-fixture"
                or not (delegation == "d080-fixture" or delegation.endswith(".d080-fixture"))):
            self.send_error(403)
            return
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        args = request["Arguments"]
        if self.path == "/execute/managed.file/preview" and args["view"] == "COLUMNS":
            self.reply({"assetId": args["assetId"], "profileId": args["profileId"],
                        "profileVersion": 1, "schemaHash": "sha256:" + "a" * 64,
                        "columnCount": 1, "view": "COLUMNS", "offset": 0, "hasMore": False,
                        "columns": [{"name": "tipologia"}]})
        elif self.path == "/execute/semantic/search":
            self.reply({"items": []})
        elif self.path == "/execute/semantic/discovery/request":
            key = args["idempotencyKey"]
            if self.headers.get("Idempotency-Key") != key:
                self.send_error(400)
                return
            self.dispatches[key] = self.dispatches.get(key, 0) + 1
            self.reply({"requestId": str(uuid4()), "status": "PENDING"})
        elif self.path == "/execute/semantic/create":
            key = args["commandKey"]
            if self.headers.get("Idempotency-Key") != key:
                self.send_error(400)
                return
            with self.proposal_lock:
                first = self.proposal["dispatches"] == 0
                if first:
                    self.proposal.update(commandKey=key, revisionId=str(uuid4()))
                self.proposal["dispatches"] += 1
                proposal = self.proposal_result()
            # Commit the owner result while withholding its acknowledgement through the crash.
            if first:
                self.release_create.wait(timeout=30)
                return
            self.reply(proposal)
        elif self.path == "/execute/semantic/read":
            with self.proposal_lock:
                if args["commandKey"] != self.proposal["commandKey"]:
                    self.send_error(404)
                    return
                self.proposal["reads"] += 1
                proposal = self.proposal_result()
            self.reply({**proposal, "state": "DRAFT", "operation": "CREATE", "result": proposal,
                        "historicalSnapshot": True, "ownerStateMustBeRechecked": True})
        elif self.path == "/execute/semantic/validate" and args["revisionId"] == self.proposal["revisionId"]:
            self.reply({"status": "FAIL", "revision_id": args["revisionId"],
                        "validated_row_version": args["expectedRowVersion"], "validation_run_id": str(uuid4())})
        else:
            self.send_error(404)

    def proposal_result(self):
        return {"revisionId": self.proposal["revisionId"], "status": "DRAFT", "rowVersion": 0,
                "semanticId": "urn:fixture:NewProperty"}


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", 8081), Owner).serve_forever()
