# alerting.py
# Tiered alert dispatcher: WARN logged to dashboard, CRITICAL paged via Teams/Email.

import os
import requests
from typing import Dict


class AlertDispatcher:
    def __init__(self, teams_webhook: str = None, email_api: str = None):
        self.teams_webhook = teams_webhook or os.getenv("TEAMS_WEBHOOK")
        self.email_api = email_api or os.getenv("EMAIL_API")

    def send(self, report: Dict, severity: str = "WARN") -> None:
        payload = {
            "table": report.get("table"),
            "status": report.get("status"),
            "failed_checks": [c for c in report.get("checks", []) if not c["passed"]],
            "severity": severity,
        }

        if severity == "CRITICAL":
            self._page_teams(payload)
        else:
            self._log_dashboard(payload)

    def _page_teams(self, payload: Dict) -> None:
        if not self.teams_webhook:
            print("CRITICAL (no webhook configured):", payload)
            return
        requests.post(self.teams_webhook, json={"text": f"*DATA QUALITY CRITICAL*\n{payload}"})

    def _log_dashboard(self, payload: Dict) -> None:
        print("WARN (logged to dashboard):", payload)
