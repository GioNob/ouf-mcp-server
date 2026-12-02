"""Exercise the unmodified MCP server over its production HTTP routes."""

from base64 import urlsafe_b64encode
from http.client import HTTPConnection
import json
from pathlib import Path
import sys
import time
from uuid import UUID, uuid4


PROTOCOL = "2026-07-28"
ISSUE_SUBJECT = "analysis-issuer"
IDENTITY = {
    "X-OUF-Gateway-Verified": "true", "X-OUF-Delegation": "d080-fixture",
    "X-OUF-Service-Principal": "mcp", "X-OUF-Principal-ID": "analyst",
    "X-OUF-Tenant-ID": "ci", "X-OUF-Actor-Type": "HUMAN",
    "X-OUF-Authentication-Context-Ref": "1", "X-OUF-Token-Issuer": "fixture",
    "X-OUF-Token-Audience": "gateway",
    "X-OUF-Granted-Scopes": "ouf.managed-source.preview ouf.semantic.discovery ouf.system.status ouf.semantic.search "
                          "ouf.semantic.discovery.status ouf.semantic.discovery.candidates ouf.semantic.propose "
                          "ouf.semantic.proposal.read ouf.semantic.review.prepare",
}


def request(port, path, data=None, headers=None, expected=200):
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        body = json.dumps(data) if data is not None else None
        conn.request("POST" if body is not None else "GET", path, body=body,
                     headers={"Content-Type": "application/json", **(headers or {})})
        response = conn.getresponse()
        if response.status != expected:
            raise RuntimeError(f"{path}: expected {expected}, received {response.status}")
        return json.load(response) if expected == 200 else None
    finally:
        conn.close()


def wait_ready(owner):
    for attempt in range(30):
        try:
            if owner:
                request(8081, "/dispatches")
            else:
                request(8080, "/health/ready", expected=204)
            return
        except ConnectionRefusedError:
            if attempt == 29:
                raise
            time.sleep(1)


def rpc(method, *, delegation=None, principal=None, **params):
    params["_meta"] = {"io.modelcontextprotocol/protocolVersion": PROTOCOL,
                       "io.modelcontextprotocol/clientCapabilities": {},
                       "io.modelcontextprotocol/clientInfo": {"name": "predecessor-return", "version": "1"}}
    headers = {**IDENTITY, "Accept": "application/json, text/event-stream",
               "Mcp-Protocol-Version": PROTOCOL, "Mcp-Method": method}
    if delegation:
        headers["X-OUF-Delegation"] = delegation
    if principal:
        headers["X-OUF-Principal-ID"] = principal
    if "name" in params:
        headers["Mcp-Name"] = params["name"]
    rpc_id = str(uuid4())
    reply = request(8080, "/mcp", {"jsonrpc": "2.0", "id": rpc_id, "method": method,
                                    "params": params}, headers)
    assert reply["id"] == rpc_id and reply["jsonrpc"] == "2.0" and "error" not in reply, method
    return reply["result"]


def tool(name, **arguments):
    result = rpc("tools/call", name=name, arguments=arguments)
    assert not result.get("isError"), (name, result["content"])
    return json.loads(result["content"][0]["text"])


def discovery(phase):
    return tool("semantic.discovery.request", requestedArtifactType="PROPERTY", intent=f"ci {phase}",
                preferredLanguages=["it"], idempotencyKey=f"d080-discovery-key-{phase}")


def seed(phase):
    asset, profile = str(uuid4()), str(uuid4())
    view = tool("source.analysis.plan", assetId=asset, profileId=profile, expectedRevision=0,
                work=[{"tool": "semantic.search", "arguments": {"q": "tipologia", "type": "PROPERTY"},
                       "columns": [0]}])
    assert view["profile"]["assetId"] == asset and view["profile"]["profileId"] == profile
    assert view["revision"] == 1 and len(view["tasks"]) == view["budget"]["plannedCalls"] == 1
    receipt = discovery(phase)
    assert receipt["status"] == "PENDING" and UUID(receipt["requestId"]).int
    # Only observations are kept outside PostgreSQL, for comparison after return.
    Path(f"/tmp/{phase}.json").write_text(json.dumps({"view": view, "requestId": receipt["requestId"]}))


def replay(phase, original):
    result = discovery(phase)
    assert result["replay"] is True and result["attemptState"] == "SUCCEEDED"
    assert UUID(result["attemptId"]).int and result["resultRef"] == original
    assert result["readArguments"] == {"requestId": original}


def read_analysis(analysis_id, read_by):
    result = rpc("tools/call", name="source.analysis.read", arguments={"analysisId": analysis_id})
    payload = json.loads(result["content"][0]["text"])
    if read_by == "candidate" or ("next" in payload and result.get("isError")):
        structured = dict(result["structuredContent"])
        step = structured.pop("next")
        assert step["contract"] == "ouf.next-step.v1"
        # task-50p: an error result also carries the same next block in its text for text-only clients.
        if result.get("isError") and "next" in payload:
            payload = dict(payload)
            assert payload.pop("next") == step, "text and structured next differ"
        assert structured == payload, "candidate changed the owner view or refusal"
    return bool(result.get("isError")), payload


def verify_analysis(written_by, read_by, *, allow_fenced=False):
    saved = json.loads(Path(f"/tmp/{written_by}.json").read_text())
    refused, view = read_analysis(saved["view"]["analysisId"], read_by)
    if refused:
        assert allow_fenced and view == {"code": "ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED", "retryable": False}, view
    else:
        assert view == saved["view"], f"changed {written_by} legacy analysis on {read_by}"
    return saved


def batch_tool(name, **arguments):
    claims = json.dumps({"v": 1, "purpose": "mcp-execute", "exp": int(time.time()) + 59}).encode()
    proof = urlsafe_b64encode(claims).decode().rstrip("=") + ".d080-fixture"
    result = rpc("tools/call", name=name, arguments=arguments, delegation=proof)
    assert not result.get("isError"), (name, result)
    body = result["structuredContent"]
    assert body["next"]["contract"] == "ouf.next-step.v1"
    return body


def batch_owner_state():
    return request(8081, "/batch-effect")


def seed_batch(analysis_id):
    offer = batch_tool("source.analysis.read", analysisId=analysis_id, view="BATCH")
    assert [item["ordinal"] for item in offer["items"]] == [0, 1]
    command = {
        "analysisId": analysis_id, "batchId": offer["batchId"],
        "expectedRevision": offer["expectedRevision"], "commandKey": str(uuid4()),
        "decisions": [{"ordinal": 0, "action": "PROPOSE", "proposal": {
            "commandKey": "chat-key", "semanticId": "urn:fixture:NewProperty", "artifactType": "PROPERTY",
            "namespace": "ouf", "localName": "NewProperty", "ownerRef": "owner", "authorityRef": "authority",
            "semanticVersion": "1.0.0", "labels": {"it": "Proprieta"}, "definition": {},
        }}],
    }
    receipt = batch_tool("source.analysis.decide", **command)
    assert receipt["decisions"] == [{"ordinal": 0, "action": "PROPOSE", "status": "RECORDED"}]
    assert receipt["revision"] == offer["expectedRevision"] + 1
    del receipt["next"]
    saved = {"command": command, "receipt": receipt}
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        effect = batch_owner_state()
        if effect["dispatches"]:
            assert effect["dispatches"] == 1 and effect["reads"] == 0
            assert UUID(effect["commandKey"]).int and UUID(effect["revisionId"]).int
            saved["effect"] = effect
            Path("/tmp/batch.json").write_text(json.dumps(saved))
            return
        time.sleep(0.05)
    raise AssertionError("candidate did not dispatch the recorded proposal")


def verify_batch_isolation():
    saved = json.loads(Path("/tmp/batch.json").read_text())
    refused, view = read_analysis(saved["command"]["analysisId"], "predecessor-return")
    # MCP #138 finds the batch in the caller's scope and rejects its newer manifest as ErrProfile.
    expected = {"code": "ANALYSIS_PROFILE_CHANGED", "retryable": False}
    assert refused and view == expected and view["retryable"] is False, (
        f"predecessor batch read: expected isError=True and view={expected!r}, "
        f"got isError={refused!r} and view={view!r}"
    )
    assert batch_owner_state() == saved["effect"], "predecessor touched the in-flight effect"


def resume_batch():
    saved = json.loads(Path("/tmp/batch.json").read_text())
    command = saved["command"]
    analysis_id = command["analysisId"]
    head = batch_tool("source.analysis.read", analysisId=analysis_id, view="STATUS")
    assert head["mode"] == "BATCH_V1" and head["revision"] == saved["receipt"]["revision"]
    offer = batch_tool("source.analysis.read", analysisId=analysis_id, view="BATCH")
    assert offer["batchId"] != command["batchId"]
    items = offer["items"]
    if items and items[0]["ordinal"] == 0:
        # Reconciliation may already have reopened the chosen column after validation.
        assert items[0]["reasonCode"] == "SEMANTIC_VALIDATION_FAILED"
        items = items[1:]
    assert [item["ordinal"] for item in items] == [1]
    receipt = batch_tool("source.analysis.decide", **command)
    del receipt["next"]
    assert receipt == saved["receipt"], "candidate changed the durable decision receipt"


def verify_batch_reconciliation():
    saved = json.loads(Path("/tmp/batch.json").read_text())
    assert batch_owner_state() == {**saved["effect"], "reads": 1}, "expected one receipt read and one mutation"
    print(saved["effect"]["revisionId"])


def verify_return():
    names = {entry["name"] for entry in rpc("tools/list")["tools"]}
    assert {"source.analysis.read", "semantic.discovery.request"} <= names
    status = request(8080, "/api/internal/v1/mcp/operations/status", {},
                     {**IDENTITY, "X-OUF-Authorization-Decision-Ref": "d080:1:ouf.system.status"})
    assert status["module"] == "MCP" and status["status"] == "HEALTHY" and status["partial"] is False
    for phase in ("predecessor", "candidate"):
        saved = verify_analysis(phase, "predecessor-return", allow_fenced=phase == "candidate")
        replay(phase, saved["requestId"])
    original = json.loads(Path("/tmp/predecessor.json").read_text())["view"]
    extension = tool("source.analysis.plan", assetId=original["profile"]["assetId"],
                     profileId=original["profile"]["profileId"], expectedRevision=original["revision"],
                     work=[{"tool": "semantic.search", "arguments": {"q": "seconda"}, "columns": [0]}])
    assert extension["revision"] == original["revision"] + 1
    assert extension["analysisId"] == original["analysisId"]
    returned = tool("source.analysis.read", analysisId=original["analysisId"])
    assert returned["tasks"] == extension["tasks"]
    Path("/tmp/return.json").write_text(json.dumps({"view": returned}))
    receipt = discovery("return")
    assert receipt["status"] == "PENDING"
    replay("return", receipt["requestId"])
    assert request(8081, "/dispatches") == {
        f"d080-discovery-key-{phase}": 1 for phase in ("predecessor", "candidate", "return")
    }, "unexpected owner dispatch count"


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["wait-owner"] | ["wait-ready"]:
            wait_ready(sys.argv[1] == "wait-owner")
        case ["seed", phase] if phase in ("predecessor", "candidate"):
            seed(phase)
        case ["issue-checkpoint"] | ["issue-checkpoint", "return"]:
            path = Path("/tmp/analysis-run-return.json" if sys.argv[-1] == "return" else "/tmp/analysis-run-command.json")
            if not path.exists():
                path.write_text(json.dumps({"mode": "ALL_COLUMNS", "commandKey": str(uuid4()),
                                            "assetId": str(uuid4()), "profileId": str(uuid4())}))
            # Keep both issue probes in the same scope, separate from the
            # ordinary result-byte window used by the legacy and batch probes.
            result = rpc("tools/call", principal=ISSUE_SUBJECT, name="source.analysis.plan",
                         arguments=json.loads(path.read_text()))
            assert result["isError"] and result["structuredContent"]["code"] == "ANALYSIS_AUTHORITY_UNAVAILABLE", result
        case ["execute-predecessor"]:
            saved = verify_analysis("predecessor", "candidate")
            view = saved["view"]
            task = tool("source.analysis.step", analysisId=view["analysisId"], taskId=view["tasks"][0]["taskId"])
            assert task["state"] == "SUCCEEDED" and task["result"] == {"items": []}
            # The predecessor must see the same newly committed step after return.
            saved["view"] = tool("source.analysis.read", analysisId=view["analysisId"])
            assert saved["view"]["tasks"][0]["state"] == "SUCCEEDED"
            Path("/tmp/predecessor.json").write_text(json.dumps(saved))
        case ["read-predecessor"]:
            verify_analysis("predecessor", "candidate")
        case ["resume-after-retention"]:
            verify_analysis("candidate", "candidate")
            verify_analysis("return", "candidate")
        case ["return"]:
            verify_return()
        case ["seed-batch", analysis_id]:
            seed_batch(analysis_id)
        case ["batch-isolated"]:
            verify_batch_isolation()
        case ["resume-batch"]:
            resume_batch()
        case ["batch-reconciled"]:
            verify_batch_reconciliation()
        case _:
            sys.exit("unknown probe")
