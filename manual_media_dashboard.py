import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


NODE_ID = "MEDIA"
DEFAULT_PORT = 8002
HOLD_SECONDS = 9.0

state_lock = threading.RLock()
state_changed = threading.Condition(state_lock)
complaints = {}


def now():
    return time.time()


def public_record(record):
    return {key: value for key, value in record.items() if key != "token_hash"}


def chain_head():
    accepted = [
        entry["record"]
        for entry in complaints.values()
        if entry["decision"] == "accepted"
    ]
    if not accepted:
        return "GENESIS"
    return accepted[-1].get("record_hash", "UNKNOWN")


def state_snapshot():
    rows = []
    for complaint_id in sorted(complaints):
        entry = complaints[complaint_id]
        record = entry["record"]
        rows.append(
            {
                "id": complaint_id,
                "complaint_type": record.get("complaint_type", "-"),
                "location": record.get("location", "-"),
                "status": entry.get("status", record.get("status", "PENDING")),
                "decision": entry["decision"],
                "record_hash": record.get("record_hash", "-"),
                "received_at": entry["received_at"],
                "decided_at": entry.get("decided_at"),
                "request_count": entry.get("request_count", 0),
            }
        )
    return {
        "node_id": NODE_ID,
        "chain_head": chain_head(),
        "total": len(rows),
        "pending": len([row for row in rows if row["decision"] == "pending"]),
        "accepted": len([row for row in rows if row["decision"] == "accepted"]),
        "rejected": len([row for row in rows if row["decision"] == "rejected"]),
        "complaints": rows,
    }


def ensure_complaint(record):
    complaint_id = int(record["id"])
    with state_changed:
        entry = complaints.get(complaint_id)
        if entry is None:
            entry = {
                "record": record,
                "decision": "pending",
                "received_at": now(),
                "decided_at": None,
                "status": record.get("status", "PENDING"),
                "request_count": 0,
            }
            complaints[complaint_id] = entry
        else:
            entry["record"] = record
        entry["request_count"] += 1
        state_changed.notify_all()
        return complaint_id, entry


def html_page():
    return """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>SENTINEL MEDIA Node</title>
  <style>
    :root {
      color-scheme: light;
      --bg: #f6f7f9;
      --panel: #ffffff;
      --ink: #1b1f24;
      --muted: #65707d;
      --line: #d8dde3;
      --ok: #147a4b;
      --warn: #9a5b00;
      --bad: #b42318;
      --brand: #255f85;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: Segoe UI, Arial, sans-serif;
      background: var(--bg);
      color: var(--ink);
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding: 18px 24px;
      border-bottom: 1px solid var(--line);
      background: var(--panel);
    }
    h1 {
      margin: 0;
      font-size: 22px;
      font-weight: 650;
      letter-spacing: 0;
    }
    main { padding: 22px 24px; }
    .stats {
      display: grid;
      grid-template-columns: repeat(4, minmax(130px, 1fr));
      gap: 12px;
      margin-bottom: 18px;
    }
    .stat, .table-wrap {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
    }
    .stat { padding: 14px; }
    .label {
      color: var(--muted);
      font-size: 12px;
      text-transform: uppercase;
      letter-spacing: 0;
    }
    .value {
      margin-top: 6px;
      font-size: 24px;
      font-weight: 700;
    }
    .table-wrap { overflow: auto; }
    table {
      width: 100%;
      border-collapse: collapse;
      min-width: 860px;
    }
    th, td {
      text-align: left;
      padding: 12px 14px;
      border-bottom: 1px solid var(--line);
      vertical-align: middle;
      font-size: 14px;
    }
    th {
      background: #eef2f5;
      color: #38434f;
      font-size: 12px;
      text-transform: uppercase;
      letter-spacing: 0;
    }
    tr:last-child td { border-bottom: 0; }
    code {
      font-family: Consolas, monospace;
      font-size: 12px;
      overflow-wrap: anywhere;
    }
    .pill {
      display: inline-block;
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 3px 9px;
      font-size: 12px;
      font-weight: 650;
    }
    .pending { color: var(--warn); border-color: #e6b35a; background: #fff7e6; }
    .accepted { color: var(--ok); border-color: #83c5a5; background: #edf9f3; }
    .rejected { color: var(--bad); border-color: #f0a6a0; background: #fff0ef; }
    .actions {
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
    }
    button {
      border: 1px solid var(--line);
      background: #ffffff;
      color: var(--ink);
      border-radius: 6px;
      padding: 8px 10px;
      font-weight: 650;
      cursor: pointer;
    }
    button.primary {
      background: var(--brand);
      border-color: var(--brand);
      color: #ffffff;
    }
    button.danger {
      color: var(--bad);
      border-color: #f0a6a0;
    }
    button:disabled {
      cursor: not-allowed;
      opacity: 0.55;
    }
    .muted { color: var(--muted); }
    @media (max-width: 700px) {
      header { align-items: flex-start; flex-direction: column; }
      main { padding: 16px; }
      .stats { grid-template-columns: repeat(2, minmax(120px, 1fr)); }
    }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>SENTINEL MEDIA Node Dashboard</h1>
      <div class="muted">Manual complaint acceptance for quorum demo</div>
    </div>
    <div class="muted">Listening on port 8002</div>
  </header>
  <main>
    <section class="stats">
      <div class="stat"><div class="label">Pending</div><div id="pending" class="value">0</div></div>
      <div class="stat"><div class="label">Accepted</div><div id="accepted" class="value">0</div></div>
      <div class="stat"><div class="label">Rejected</div><div id="rejected" class="value">0</div></div>
      <div class="stat"><div class="label">Chain Head</div><div id="head" class="value" style="font-size:14px; overflow-wrap:anywhere;">-</div></div>
    </section>
    <section class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>ID</th>
            <th>Type</th>
            <th>Location</th>
            <th>Status</th>
            <th>Decision</th>
            <th>Hash</th>
            <th>Requests</th>
            <th>Action</th>
          </tr>
        </thead>
        <tbody id="rows">
          <tr><td colspan="8" class="muted">Waiting for complaints...</td></tr>
        </tbody>
      </table>
    </section>
  </main>
  <script>
    function shortHash(value) {
      if (!value) return "-";
      return value.slice(0, 12) + "...";
    }
    function pill(decision) {
      return `<span class="pill ${decision}">${decision.toUpperCase()}</span>`;
    }
    async function act(id, action) {
      const res = await fetch(`/api/${action}/${id}`, { method: "POST" });
      if (!res.ok) {
        const text = await res.text();
        alert(text);
      }
      await load();
    }
    async function load() {
      const res = await fetch("/api/state");
      const state = await res.json();
      document.getElementById("pending").textContent = state.pending;
      document.getElementById("accepted").textContent = state.accepted;
      document.getElementById("rejected").textContent = state.rejected;
      document.getElementById("head").textContent = shortHash(state.chain_head);
      const body = document.getElementById("rows");
      if (!state.complaints.length) {
        body.innerHTML = '<tr><td colspan="8" class="muted">Waiting for complaints...</td></tr>';
        return;
      }
      body.innerHTML = state.complaints.map((row) => {
        const disabled = row.decision !== "pending" ? "disabled" : "";
        return `<tr>
          <td>${row.id}</td>
          <td>${row.complaint_type}</td>
          <td>${row.location}</td>
          <td>${row.status}</td>
          <td>${pill(row.decision)}</td>
          <td><code>${shortHash(row.record_hash)}</code></td>
          <td>${row.request_count}</td>
          <td>
            <div class="actions">
              <button class="primary" ${disabled} onclick="act(${row.id}, 'accept')">Accept</button>
              <button class="danger" ${disabled} onclick="act(${row.id}, 'reject')">Reject</button>
            </div>
          </td>
        </tr>`;
      }).join("");
    }
    load();
    setInterval(load, 1000);
  </script>
</body>
</html>"""


class ManualMediaHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print(f"[{NODE_ID}] {self.address_string()} - {fmt % args}")

    def read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        return json.loads(raw.decode("utf-8"))

    def send_json(self, status, payload):
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_html(self):
        body = html_page().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path

        if path in ("/", "/dashboard"):
            self.send_html()
            return

        if path == "/api/state":
            with state_lock:
                self.send_json(200, state_snapshot())
            return

        if path in ("/status", "/chain/all"):
            with state_lock:
                snapshot = state_snapshot()
                accepted_records = [
                    public_record(entry["record"])
                    for entry in complaints.values()
                    if entry["decision"] == "accepted"
                ]
            if path == "/status":
                self.send_json(
                    200,
                    {
                        "node_id": NODE_ID,
                        "status": "ONLINE_MANUAL_APPROVAL",
                        "simulating_disagreement": False,
                        "disagreeing_complaints": [],
                        "chain_valid": True,
                        "pending": snapshot["pending"],
                        "accepted": snapshot["accepted"],
                    },
                )
            else:
                self.send_json(
                    200,
                    {
                        "node_id": NODE_ID,
                        "complaints": accepted_records,
                        "chain_head": snapshot["chain_head"],
                        "total": len(accepted_records),
                    },
                )
            return

        if path == "/chain/head":
            with state_lock:
                self.send_json(200, {"node_id": NODE_ID, "chain_head": chain_head()})
            return

        if path == "/chain/verify":
            self.send_json(
                200,
                {
                    "valid": True,
                    "node_id": NODE_ID,
                    "message": "Manual MEDIA node chain is valid.",
                    "tampered_record": None,
                },
            )
            return

        if path.startswith("/complaint/"):
            try:
                complaint_id = int(path.split("/")[2])
            except (IndexError, ValueError):
                self.send_json(404, {"detail": "Complaint not found"})
                return
            with state_lock:
                entry = complaints.get(complaint_id)
                if entry is None or entry["decision"] != "accepted":
                    self.send_json(404, {"detail": "Complaint not found"})
                else:
                    self.send_json(200, public_record(entry["record"]))
            return

        self.send_json(404, {"detail": "Not found"})

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/complaint/receive":
            try:
                record = self.read_json()
                complaint_id, entry = ensure_complaint(record)
            except Exception as exc:
                self.send_json(400, {"success": False, "detail": str(exc)})
                return

            deadline = now() + HOLD_SECONDS
            with state_changed:
                while entry["decision"] == "pending" and now() < deadline:
                    state_changed.wait(timeout=0.25)

                if entry["decision"] == "accepted":
                    self.send_json(
                        200,
                        {
                            "success": True,
                            "node_id": NODE_ID,
                            "complaint_id": complaint_id,
                            "record_hash": entry["record"].get("record_hash"),
                            "acknowledged_at": now(),
                        },
                    )
                    return

                status = 503
                message = "Waiting for manual MEDIA approval"
                if entry["decision"] == "rejected":
                    message = "Rejected by MEDIA dashboard"
                self.send_json(
                    status,
                    {
                        "success": False,
                        "node_id": NODE_ID,
                        "complaint_id": complaint_id,
                        "message": message,
                    },
                )
                return

        if path.startswith("/api/accept/") or path.startswith("/api/reject/"):
            action = "accepted" if path.startswith("/api/accept/") else "rejected"
            try:
                complaint_id = int(path.rsplit("/", 1)[1])
            except ValueError:
                self.send_json(400, {"detail": "Invalid complaint ID"})
                return
            with state_changed:
                entry = complaints.get(complaint_id)
                if entry is None:
                    self.send_json(404, {"detail": "Complaint not found"})
                    return
                entry["decision"] = action
                entry["decided_at"] = now()
                if action == "accepted":
                    entry["status"] = "ACKNOWLEDGED"
                    entry["record"]["status"] = "ACKNOWLEDGED"
                state_changed.notify_all()
            self.send_json(
                200,
                {
                    "success": True,
                    "node_id": NODE_ID,
                    "complaint_id": complaint_id,
                    "decision": action,
                },
            )
            return

        if path.startswith("/complaint/") and path.endswith("/status"):
            try:
                complaint_id = int(path.split("/")[2])
                body = self.read_json()
            except Exception as exc:
                self.send_json(400, {"detail": str(exc)})
                return
            with state_changed:
                entry = complaints.get(complaint_id)
                if entry is not None:
                    status = body.get("status", "ACKNOWLEDGED")
                    entry["status"] = status
                    entry["record"]["status"] = status
                    state_changed.notify_all()
            self.send_json(
                200,
                {
                    "success": True,
                    "node_id": NODE_ID,
                    "complaint_id": complaint_id,
                    "status": body.get("status", "ACKNOWLEDGED"),
                },
            )
            return

        if path == "/sync/hash":
            body = self.read_json()
            with state_lock:
                their_total = int(body.get("total_records", 0))
                our_total = len(
                    [
                        entry
                        for entry in complaints.values()
                        if entry["decision"] == "accepted"
                    ]
                )
                match = their_total == our_total and body.get("chain_head") == chain_head()
            self.send_json(
                200,
                {
                    "match": match,
                    "node_id": NODE_ID,
                    "our_total": our_total,
                    "their_total": their_total,
                    "our_head": chain_head(),
                    "their_head": body.get("chain_head"),
                },
            )
            return

        self.send_json(404, {"detail": "Not found"})


def parse_args():
    parser = argparse.ArgumentParser(
        description="Manual MEDIA node with dashboard approval for SENTINEL demos."
    )
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--hold-seconds", type=float, default=HOLD_SECONDS)
    return parser.parse_args()


def main():
    global HOLD_SECONDS
    args = parse_args()
    HOLD_SECONDS = args.hold_seconds

    server = ThreadingHTTPServer((args.host, args.port), ManualMediaHandler)
    print(f"{NODE_ID} manual dashboard node running on http://{args.host}:{args.port}")
    print(f"Open http://localhost:{args.port}/dashboard on the MEDIA laptop")
    print("Click Accept while the complaint submission is waiting.")
    server.serve_forever()


if __name__ == "__main__":
    main()
