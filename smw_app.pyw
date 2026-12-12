"""Windowless launcher for SMW (double-click, or started by SMW.exe).

Starts the web UI without a terminal and opens the browser. If SMW is already running it only opens the
browser, so clicking the icon twice never starts a second copy. Messages go to output/smw-server.log.
Stop it with the Quit button in the UI."""
import os
import socket
import sys
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
PORT = int(os.environ.get("SMW_PORT", "8765"))

with socket.socket() as probe:
    probe.settimeout(0.5)
    if probe.connect_ex(("127.0.0.1", PORT)) == 0:      # already running
        webbrowser.open(f"http://localhost:{PORT}/")
        sys.exit(0)

(ROOT / "output").mkdir(exist_ok=True)
log = open(ROOT / "output" / "smw-server.log", "a", buffering=1, encoding="utf-8")
sys.stdout = sys.stderr = log          # pythonw has no console to print to

from sigcom.web.server import serve  # noqa: E402

try:
    serve("config/sigcom.yaml", port=PORT, open_browser=True)
except Exception as exc:               # e.g. port taken by something else
    log.write(f"SMW could not start: {exc}\n")
    raise
