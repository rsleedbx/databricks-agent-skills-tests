#!/usr/bin/env python3
"""traffic.py: Mautic's own writes, as a user's traffic would make them, so the source changes the way the app changes it
(not the way a generic generator would). Runs on the host with the Mautic containers; one round of:
  pixel   HITS tracking-pixel page hits (/mtracking.gif: page_hits, lead_event_log, new anonymous contacts)
  form    FORMS posts of form 1 (/form/submit: form_submissions, form_results_1_*, a contact made or updated)
  api     CONTACTS contacts created, then edited (leads updated), added to segment 1, then a third of them removed
          from it and a fifth deleted (the REST API, basic auth)
  email   template e-mail 1 to the newest OPENS contacts (the API, a null mailer: email_stats inserted), then each one
          opened (its tracking pixel, /email/<hash>.gif: email_stats updated in place, email_stats_devices)
  cron    mautic:segments:update, mautic:campaigns:update, mautic:campaigns:trigger, mautic:messages:send,
          mautic:webhooks:process (the scheduled jobs: segment and campaign membership, campaign events)
Needs: BASE (the web container's URL, e.g. http://127.0.0.1:18080), AUTH (user:password of a Mautic admin), WEB (the
web container's name, for the cron commands), PODMAN (the podman command); optional HITS (20), FORMS (10), CONTACTS (10),
SEED (the round: makes the names and e-mails unique per round), OPENS (10), STEPS ("pixel form api email cron").
Prints one line per step: what it sent, and how many requests failed. Ships with mautic_host.py (same folder).

    from traffic import main; main([])     # reads its settings from the environment
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mautic_host import UA, basic, http, multipart, podman

CRON = ["mautic:segments:update", "mautic:campaigns:update", "mautic:campaigns:trigger", "mautic:messages:send",
        "mautic:webhooks:process"]


def open_hashes(stats, n: int) -> list:
    """The tracking hashes of the e-mails not yet opened (is_read "0"), the last n of them."""
    out = [s["tracking_hash"] for s in stats or [] if isinstance(s, dict) and str(s.get("is_read")) == "0"
           and s.get("tracking_hash")]
    return out[-n:] if n else out


def contact_ids(answer) -> list:
    """The keys of a contacts answer (its contacts object's keys), in order."""
    contacts = (answer or {}).get("contacts") or {}
    return list(contacts.keys()) if isinstance(contacts, dict) else []


def _json(raw: bytes):
    try:
        return json.loads(raw or b"null")
    except ValueError:
        return None


def main(argv=None) -> int:
    for k in ("BASE", "AUTH", "WEB", "PODMAN"):
        if not os.environ.get(k):
            print(f"{k} is required")
            return 1
    base, auth, web = os.environ["BASE"], os.environ["AUTH"], os.environ["WEB"]
    hits = int(os.environ.get("HITS") or 20)
    forms = int(os.environ.get("FORMS") or 10)
    contacts_n = int(os.environ.get("CONTACTS") or 10)
    opens = int(os.environ.get("OPENS") or 10)
    seed = os.environ.get("SEED") or str(int(time.time()))
    steps = (os.environ.get("STEPS") or "pixel form api email cron").split()

    def get(url: str) -> int:
        return http("GET", url, {"User-Agent": UA})[0]

    def api(method: str, path: str, body=None):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Authorization": basic(auth), "Content-Type": "application/json"}
        _, raw = http(method, base + path, headers, data)
        return _json(raw)

    def ok(answer, key: str) -> bool:
        return bool(isinstance(answer, dict) and answer.get(key))

    for step in steps:
        if step == "pixel":
            bad = 0
            for i in range(1, hits + 1):
                url = (f"{base}/mtracking.gif?page_url=https%3A%2F%2Fexample.com%2Fp{i % 7}&page_title=Page+{i % 7}"
                       f"&page_referrer=&r{seed}-{i}")
                if get(url) != 200:
                    bad += 1
            print(f"pixel: {hits} hits, {bad} failed")
        elif step == "form":
            bad = 0
            for i in range(1, forms + 1):
                body, ctype = multipart([("mauticform[formId]", "1"), ("mauticform[return]", ""),
                                         ("mauticform[name]", f"Visitor {seed}-{i}"),
                                         ("mauticform[email]", f"v{seed}-{i}@example.com"),
                                         ("mauticform[numberofattendees]", str(i % 5 + 1))])
                code, _ = http("POST", f"{base}/form/submit?formId=1", {"User-Agent": UA, "Content-Type": ctype}, body)
                if code not in (200, 302):
                    bad += 1
            print(f"form: {forms} posts, {bad} failed")
        elif step == "api":
            ids, bad = [], 0
            for i in range(1, contacts_n + 1):
                made = api("POST", "/api/contacts/new",
                           {"firstname": f"C{seed}", "lastname": f"N{i}", "email": f"c{seed}-{i}@example.com"})
                cid = ((made or {}).get("contact") or {}).get("id") if isinstance(made, dict) else None
                if cid:
                    ids.append(cid)
                else:
                    bad += 1
            for cid in ids:
                if not ok(api("PATCH", f"/api/contacts/{cid}/edit", {"city": f"City {cid % 9}", "points": cid % 50}),
                          "contact"):
                    bad += 1
                if not ok(api("POST", f"/api/segments/1/contact/{cid}/add"), "success"):
                    bad += 1
            for n, cid in enumerate(ids, 1):
                if n % 3 == 0 and not ok(api("POST", f"/api/segments/1/contact/{cid}/remove"), "success"):
                    bad += 1
                if n % 5 == 0 and not ok(api("DELETE", f"/api/contacts/{cid}/delete"), "contact"):
                    bad += 1
            print(f"api: {len(ids)} contacts created and edited, added to segment 1, {len(ids) // 3} removed, "
                  f"{len(ids) // 5} deleted; {bad} failed")
        elif step == "email":
            cids = contact_ids(api("GET", f"/api/contacts?limit={opens}&orderBy=id&orderByDir=desc"
                                          "&search=email:%25example.com"))
            bad, sent = 0, 0
            for c in cids:
                if ok(api("POST", f"/api/emails/1/contact/{c}/send"), "success"):
                    sent += 1
                else:
                    bad += 1
            stats = (api("GET", "/api/stats/email_stats?limit=1000") or {}).get("stats")
            n = 0
            for h in open_hashes(stats, opens):
                n += 1
                if get(f"{base}/email/{h}.gif") != 200:
                    bad += 1
            print(f"email: {sent} sent, {n} opened; {bad} failed")
        elif step == "cron":
            for c in CRON:
                rc = subprocess.run(podman() + ["exec", "-u", "www-data", web, "php", "/var/www/html/bin/console", c,
                                                "--no-interaction"], stdout=subprocess.DEVNULL,
                                    stderr=subprocess.DEVNULL, check=False).returncode
                print(f"cron: {c} {'ok' if rc == 0 else 'failed'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
