"""Local runner for the NSE swing report.

Same logic as main.py, but runs on your machine:
  - Firestore replaced with on-disk JSON files in ./data/
  - send_email() saves HTML to ./reports/ instead of emailing
    (unless GMAIL_USER / GMAIL_PASSWORD / TO_EMAIL_GROUP env vars are set)

Usage (from cloud_function copy/):
  python main_local.py             # auto: morning if before 4 PM IST, else evening
  python main_local.py morning     # force morning brief (refreshes news on yesterday's picks)
  python main_local.py evening     # force full scan
  python main_local.py auto        # explicit auto-dispatch

First run will be slow (~3-5 min): it backfills ~280 trading days of bhavcopy
into ./data/bhavcopy/. Subsequent runs are fast (only fetches today).

Env vars used (all optional):
  MARKETAUX_API_TOKEN   — enables Marketaux news provider
  GEMINI_API_KEY        — enables Gemini LLM for sentiment + drop-reason analysis
  GEMINI_MODEL          — override default model (gemini-2.5-flash)
  GMAIL_USER / GMAIL_PASSWORD / TO_EMAIL_GROUP — actually email instead of save-to-disk
  LOCAL_DATA_DIR        — override storage location (default: ./data)
"""

import json
import os
import sys
import types
from datetime import datetime
from pathlib import Path


# ── 0) Load .env (if present) BEFORE anything reads os.environ ───────────────
# Silent no-op if python-dotenv isn't installed or .env doesn't exist.
try:
    from dotenv import load_dotenv
    _env_path = Path(__file__).parent / ".env"
    if _env_path.exists():
        load_dotenv(_env_path)
        print(f"[env] loaded {_env_path}")
except ImportError:
    pass


# ── 1) Stub `google.cloud.firestore` BEFORE importing main ───────────────────
# This avoids needing GCP credentials locally. We swap in a fake module that
# exposes the few names main.py uses; we override the real `db` after import.

class _FakeQuery:
    DESCENDING = "DESCENDING"
    ASCENDING = "ASCENDING"


_fake_firestore = types.SimpleNamespace(
    Query=_FakeQuery,
    SERVER_TIMESTAMP="__SERVER_TIMESTAMP__",
    Client=lambda **kwargs: None,  # never actually called — we override `db` below
)

_google_cloud_pkg = types.ModuleType("google.cloud")
_google_cloud_pkg.firestore = _fake_firestore
sys.modules["google.cloud"] = _google_cloud_pkg
sys.modules["google.cloud.firestore"] = _fake_firestore


# ── 2) Now import main with our stubbed firestore in place ───────────────────
import main  # noqa: E402  (must come after sys.modules patch above)


# ── 3) On-disk Firestore shim ────────────────────────────────────────────────

DATA_DIR = Path(os.environ.get("LOCAL_DATA_DIR", "./data"))


def _serialize(payload):
    """Recursively replace SERVER_TIMESTAMP sentinel and date-likes for JSON."""
    if isinstance(payload, dict):
        return {k: _serialize(v) for k, v in payload.items()}
    if isinstance(payload, list):
        return [_serialize(v) for v in payload]
    if payload == _fake_firestore.SERVER_TIMESTAMP:
        return datetime.utcnow().isoformat()
    return payload


class _DocSnapshot:
    def __init__(self, id_, data, ref):
        self.id = id_
        self._data = data
        self.reference = ref

    @property
    def exists(self):
        return self._data is not None

    def to_dict(self):
        return self._data


class _LocalDoc:
    def __init__(self, coll_path: Path, doc_id: str):
        self._coll_path = coll_path
        self._id = doc_id
        self._path = coll_path / f"{doc_id}.json"

    @property
    def id(self):
        return self._id

    def set(self, payload, merge: bool = False):
        self._coll_path.mkdir(parents=True, exist_ok=True)
        if merge and self._path.exists():
            try:
                existing = json.loads(self._path.read_text(encoding="utf-8"))
                if isinstance(existing, dict) and isinstance(payload, dict):
                    existing.update(payload)
                    payload = existing
            except Exception:
                pass
        self._path.write_text(
            json.dumps(_serialize(payload), indent=2, default=str),
            encoding="utf-8",
        )

    def get(self):
        if not self._path.exists():
            return _DocSnapshot(self._id, None, self)
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            return _DocSnapshot(self._id, data, self)
        except Exception:
            return _DocSnapshot(self._id, None, self)


class _LocalQuery:
    """Chainable query mimicking the Firestore client's where/order_by/limit/stream."""

    def __init__(self, coll_path: Path):
        self._coll_path = coll_path
        self._filters: list = []
        self._order: str | None = None
        self._desc: bool = False
        self._limit: int | None = None

    def where(self, field, op, value):
        self._filters.append((field, op, value))
        return self

    def order_by(self, field, direction=None):
        self._order = field
        if direction and str(direction).upper().startswith("DESC"):
            self._desc = True
        return self

    def select(self, fields):  # noqa: ARG002 — Firestore-side optimization, no-op locally
        return self

    def limit(self, n):
        self._limit = n
        return self

    def stream(self):
        if not self._coll_path.exists():
            return
        items: list[tuple[str, dict]] = []
        for path in self._coll_path.glob("*.json"):
            try:
                items.append((path.stem, json.loads(path.read_text(encoding="utf-8"))))
            except Exception:
                continue

        def passes(doc_data: dict) -> bool:
            for field, op, value in self._filters:
                v = doc_data.get(field)
                if op == "<":
                    if not (v is not None and v < value):
                        return False
                elif op == "<=":
                    if not (v is not None and v <= value):
                        return False
                elif op == ">":
                    if not (v is not None and v > value):
                        return False
                elif op == ">=":
                    if not (v is not None and v >= value):
                        return False
                elif op == "==":
                    if v != value:
                        return False
            return True

        items = [(i, d) for i, d in items if passes(d)]
        if self._order:
            items.sort(key=lambda t: t[1].get(self._order) or "", reverse=self._desc)
        if self._limit is not None:
            items = items[: self._limit]
        for id_, data in items:
            yield _DocSnapshot(id_, data, _LocalDoc(self._coll_path, id_))


class _LocalCollection:
    def __init__(self, root: Path, name: str):
        self._path = root / name

    def document(self, doc_id):
        return _LocalDoc(self._path, doc_id)

    def order_by(self, field, direction=None):
        return _LocalQuery(self._path).order_by(field, direction)

    def where(self, field, op, value):
        return _LocalQuery(self._path).where(field, op, value)

    def select(self, fields):
        return _LocalQuery(self._path).select(fields)

    def stream(self):
        return _LocalQuery(self._path).stream()


class _LocalDB:
    def collection(self, name):
        return _LocalCollection(DATA_DIR, name)


# ── 4) Wire local DB + redirect email to ./reports/ ──────────────────────────

main.db = _LocalDB()

_real_send_email = main.send_email


def _local_send_email(html_content: str, subject: str | None = None):
    """Save HTML to ./reports/ unless SMTP creds are set, in which case email it."""
    if main.SMTP_USER and main.SMTP_PASSWORD and main.TO_EMAIL:
        return _real_send_email(html_content, subject)
    reports = Path("./reports")
    reports.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    safe_subj = (subject or "report").replace(" ", "_").replace("/", "-").replace(":", "")
    out_path = reports / f"{safe_subj}_{ts}.html"
    out_path.write_text(html_content, encoding="utf-8")
    print(f"\n📧 Report written to: {out_path.resolve()}")
    print(f"   Open with: start {out_path}    (Windows)")
    print(f"            : open  {out_path}    (macOS)\n")


main.send_email = _local_send_email


# ── 5) Entry point ───────────────────────────────────────────────────────────

def _print_banner(mode: str):
    print("─" * 70)
    print("NSE Swing — local runner")
    print("─" * 70)
    print(f"Data dir:    {DATA_DIR.resolve()}")
    print(f"Reports:     {Path('./reports').resolve()}")
    print(f"Mode:        {mode}")
    print(f"Marketaux:   {'configured' if main.MARKETAUX_API_TOKEN else 'NOT set (news will use Google fallback only)'}")
    print(f"Gemini:      {f'configured ({main.GEMINI_MODEL})' if main.GEMINI_API_KEY else 'NOT set (sentiment will use VADER + heuristic reasons)'}")
    print(f"SMTP:        {'configured (will email)' if (main.SMTP_USER and main.SMTP_PASSWORD and main.TO_EMAIL) else 'NOT set (will save HTML to disk)'}")
    print("─" * 70)


if __name__ == "__main__":
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    mode = (sys.argv[1] if len(sys.argv) > 1 else "auto").lower().strip()
    if mode not in ("auto", "morning", "evening"):
        print(f"Unknown mode: {mode!r}. Use: morning, evening, or auto.")
        sys.exit(1)

    _print_banner(mode)

    # Use Flask's test client — gives hello_http a proper request context so
    # `flask_request.args.get('mode')` works.
    client = main.app.test_client()
    if mode == "morning":
        path = "/?mode=morning"
    elif mode == "evening":
        path = "/?mode=evening"
    else:
        path = "/"

    print(f"\nDispatching {path}\n")
    response = client.get(path)
    body = response.get_data(as_text=True)
    status = response.status_code
    print(f"\nStatus: {status}")
    print(f"Body:   {body}")
    sys.exit(0 if status == 200 else 1)
