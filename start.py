"""
start.py: Railway start command for both services in this repo.

The bot and the NVR Stats website deploy from the same repo, so Railway
would give both the same start command. This picks the right one:

  - the website when the Railway service is named nvr-web (or WEB_SERVICE=1)
  - the bot otherwise
"""

import os
import sys

service = os.getenv("RAILWAY_SERVICE_NAME", "").strip().lower()
if service == "nvr-web" or os.getenv("WEB_SERVICE") == "1":
    port = os.getenv("PORT", "8080")
    os.execvp(sys.executable, [sys.executable, "-m", "uvicorn", "web.app:app",
                               "--host", "0.0.0.0", "--port", port])
else:
    os.execvp(sys.executable, [sys.executable, "main.py"])
