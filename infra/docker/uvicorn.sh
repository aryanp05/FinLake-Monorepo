#!/usr/bin/env bash
set -e
exec uvicorn fastapi_agents.app.main:app --host 0.0.0.0 --port 8080
