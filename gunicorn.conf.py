"""Gunicorn settings for the feed service with uvicorn workers.

    gunicorn -c gunicorn.conf.py feed_service.app:app

Each worker runs the app's lifespan after it was forked, so each worker has
its own Traffical client, sink and collector connection. No gunicorn server
hook is needed for that. The master process never creates a client.
"""

import os

bind = os.environ.get("BIND", "127.0.0.1:8000")
workers = int(os.environ.get("WEB_CONCURRENCY", "2"))
worker_class = "uvicorn_worker.UvicornWorker"

# On SIGTERM a worker finishes its requests and then runs the lifespan
# shutdown, which closes the client and delivers the queued assignment rows.
# Gunicorn kills a worker that takes longer than this, so keep it above the
# service's shutdown budget (Settings.shutdown_budget_seconds, about 17 s
# with the defaults).
graceful_timeout = 30
