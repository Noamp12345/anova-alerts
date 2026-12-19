#!/usr/bin/env python3
"""
Anova sous-vide watchdog: sends a phone alert (via ntfy) when the cooker's
state changes, stops reporting (power cut / Wi-Fi lost), or the water drops
well below the target temperature.

Needs: Python 3.9+, `pip install websockets`
Env:   ANOVA_TOKEN  personal access token from the Anova Oven app (anova-...)
       NTFY_TOPIC   your private ntfy topic name
"""
import argparse
import asyncio
import json
import os
import sys
import time
import urllib.request
from collections import deque

import websockets

WS_URL = os.environ.get("ANOVA_WS_URL", "wss://devices.anovaculinary.io")
NTFY_SERVER = os.environ.get("NTFY_SERVER", "https://ntfy.sh").rstrip("/")


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def _norm(k):
    return str(k).replace("-", "").replace("_", "").lower()


def find_first(obj, keys):
    """Shallowest scalar value whose key matches one of `keys` (case/dash-insensitive)."""
    wanted = {_norm(k) for k in keys}
    q = deque([obj])
    while q:
        o = q.popleft()
        if isinstance(o, dict):
            for k, v in o.items():
                if _norm(k) in wanted and not isinstance(v, (dict, list)):
                    return v
            q.extend(v for v in o.values() if isinstance(v, (dict, list)))
        elif isinstance(o, list):
            q.extend(o)
    return None


def find_node(obj, key):
    """Shallowest dict/list stored under `key`."""
    q = deque([obj])
    while q:
        o = q.popleft()
        if isinstance(o, dict):
            for k, v in o.items():
                if _norm(k) == _norm(key) and isinstance(v, (dict, list)):
                    return v
            q.extend(v for v in o.values() if isinstance(v, (dict, list)))
        elif isinstance(o, list):
            q.extend(o)
    return None


def to_float(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def read_status(payload):
    """A readable fingerprint of the device status, e.g. 'mode=COOK state=PREHEATING'."""
    parts = []
    for key in ("mode", "state", "jobStatus", "status"):
        v = find_first(payload, [key])
        if v not in (None, ""):
            parts.append(f"{key}={v}")
    return " ".join(parts) or None


def read_temps(payload):
    water = to_float(find_first(payload, ["waterTemperature", "currentTemperature"]))
    if water is None:
        node = find_node(payload, "waterTemperatureSensor")
        water = to_float(find_first(node, ["celsius"])) if node else None
    target = to_float(find_first(payload, ["targetTemperature", "setpoint"]))
    return water, target


def flatten(o, prefix="", out=None):
    """Key paths with values, ids/names redacted: for diagnosing the message format."""
    out = [] if out is None else out
    if isinstance(o, dict):
        for k, v in o.items():
            flatten(v, f"{prefix}.{k}" if prefix else str(k), out)
    elif isinstance(o, list):
        for i, v in enumerate(o[:5]):
            flatten(v, f"{prefix}[{i}]", out)
    else:
        key = prefix.rsplit(".", 1)[-1].lower()
        hide = key.endswith("id") or any(w in key for w in ("name", "token", "serial", "mac", "ssid", "secret", "email", "user"))
        out.append(f"{prefix}={'<x>' if hide else str(o)[:40]}")
    return out


class Tracker:
    def __init__(self, args):
        self.args = args
        self.devs = {}
        self.last_alert = {}
        self.state_file = args.state_file
        if self.state_file and os.path.exists(self.state_file):
            try:
                with open(self.state_file) as f:
                    self.devs = json.load(f)
            except (OSError, ValueError):
                self.devs = {}
        self.meta = self.devs.pop("_meta", {}) if isinstance(self.devs, dict) else {}
        self.devs = {c: d for c, d in self.devs.items()
                     if d.get("status") or d.get("water") is not None or not d.get("last_seen")}
        self.shapes = {}

    def save(self):
        if self.state_file:
            with open(self.state_file, "w") as f:
                json.dump({**self.devs, "_meta": self.meta}, f)

    def dev(self, cid, name=None):
        d = self.devs.setdefault(cid, {"name": name or cid, "status": None,
                                       "last_seen": None, "stale": False, "low_since": None,
                                       "low_alerted": False})
        if name:
            d["name"] = name
        return d

    def alert(self, key, title, text, priority=5, cooldown=0):
        now = time.time()
        if cooldown and now - self.last_alert.get(key, 0) < cooldown:
            return
        self.last_alert[key] = now
        log("ALERT:", title, "-", text)
        if self.args.dry_run:
            return
        topic = os.environ.get("NTFY_TOPIC")
        if not topic:
            log("NTFY_TOPIC לא מוגדר - ההתראה לא נשלחה לטלפון")
            return
        body = json.dumps({"topic": topic, "title": title, "message": text,
                           "priority": priority}).encode()
        req = urllib.request.Request(NTFY_SERVER, data=body,
                                     headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=15).read()
        except Exception as e:  # keep watching even if a notification fails
            log("שליחת ההתראה נכשלה:", e)

    def handle(self, raw):
        try:
            msg = json.loads(raw)
        except ValueError:
            return
        if self.args.debug:
            log("RAW:", json.dumps(msg)[:1500])
        cmd = str(msg.get("command", "")).upper()
        payload = msg.get("payload")
        if "WIFI_LIST" in cmd and isinstance(payload, list):
            for d in payload:
                if isinstance(d, dict) and d.get("cookerId"):
                    self.dev(d["cookerId"], d.get("name"))
            return
        if payload is not None and cmd not in self.shapes:
            self.shapes[cmd] = flatten(payload)
        if "STATE" not in cmd or payload is None:
            return
        status = read_status(payload)
        water, target = read_temps(payload)
        if status is None and water is None:
            return  # nothing we understand: do not count it as a device heartbeat
        cid = find_first(payload, ["cookerId", "id"]) or (
            next(iter(self.devs)) if len(self.devs) == 1 else "anova")
        d = self.dev(cid)
        now = time.time()
        d["last_seen"] = now

        if d["stale"]:
            d["stale"] = False
            self.alert(f"back-{cid}", f"✅ {d['name']} חזר לדווח",
                       f"המכשיר מחובר שוב. מצב: {read_status(payload) or 'לא ידוע'}", priority=3)

        if status and status != d["status"]:
            if d["status"] is not None:
                self.alert(f"chg-{cid}-{status}", f"⚠️ {d['name']}: המצב השתנה",
                           f"{d['status']}  ←  {status}")
            d["status"] = status

        cooking = status is not None and "idle" not in status.lower()
        if cooking and water is not None and target is not None and water < target - self.args.drop:
            d["low_since"] = d["low_since"] or now
        else:
            if d.get("low_alerted") and cooking and water is not None:
                self.alert(f"temp-ok-{cid}", f"✅ {d['name']}: הטמפרטורה חזרה ליעד",
                           f"{water}° (יעד {target}°)", priority=3)
            d["low_since"], d["low_alerted"] = None, False
        d["water"], d["target"] = water, target

    def evaluate(self, now=None):
        now = now or time.time()
        for cid, d in self.devs.items():
            seen = d.get("last_seen")
            if seen and not d["stale"] and now - seen > self.args.stale:
                d["stale"] = True
                self.alert(f"stale-{cid}", f"🚨 {d['name']} הפסיק לדווח",
                           f"אין עדכון כבר {int((now - seen) / 60)} דקות. "
                           f"ייתכן שאין חשמל או שהמכשיר התנתק מה-Wi-Fi. "
                           f"מצב אחרון: {d['status']}")
            low = d.get("low_since")
            if low and not d.get("low_alerted") and now - low > self.args.low_minutes * 60:
                d["low_alerted"] = True
                self.alert(f"temp-{cid}", f"🌡️ {d['name']}: המים קרים מהיעד",
                           f"{d.get('water')}° לעומת יעד {d.get('target')}° "
                           f"כבר {int((now - low) / 60)} דקות")

    def report_setup(self, connected):
        """Once-mode health: confirm the setup on first success, flag repeated failures."""
        m = self.meta
        if not connected:
            m["fails"] = m.get("fails", 0) + 1
            if not m.get("announced") and m.get("diag") != "conn":
                m["diag"] = "conn"
                self.alert("diag", "❌ ההתקנה: החיבור ל-Anova נכשל",
                           "בדוק שהטוקן ANOVA_TOKEN הועתק נכון (מתחיל ב-anova-).")
            elif m.get("announced") and m["fails"] == 3:
                self.alert("fails", "⚠️ אין חיבור ל-Anova",
                           "3 בדיקות רצופות נכשלו. ייתכן שהטוקן בוטל.")
            return
        m["fails"] = 0
        if m.get("announced"):
            return
        seen = {c: d for c, d in self.devs.items() if d.get("last_seen")}
        if seen:
            lines = [f"{d['name']}: {d.get('status') or 'מחובר'}" for d in seen.values()]
            self.alert("ok", "✅ ההתקנה עובדת", "\n".join(lines) +
                       "\nמעכשיו תקבל התראה על שינוי מצב או הפסקת דיווח.", priority=3)
            m["announced"] = True
            m.pop("diag", None)
        elif m.get("diag") != "nodev":
            m["diag"] = "nodev"
            self.alert("diag", "⚠️ החיבור עובד אבל לא נראה מכשיר",
                       "וודא שהמכשיר דלוק, מחובר ל-Wi-Fi, ושהטוקן נוצר באותו חשבון Anova.")

    def report_shape(self):
        """One-time diagnostic: send the (redacted) message layout, once while idle and once while cooking."""
        if not self.shapes:
            return
        idle = any("idle" in (d.get("status") or "").lower() for d in self.devs.values())
        flag = "shape_idle" if idle else "shape_cook"
        if self.meta.get(flag):
            return
        self.meta[flag] = True
        lines = []
        for cmd, fl in self.shapes.items():
            lines.append(f"## {cmd}")
            lines.extend(fl[:70])
        self.alert("shape", "🔧 מבנה הודעות (לאבחון)", "\n".join(lines)[:3500], priority=2)


def ws_url():
    token = os.environ.get("ANOVA_TOKEN")
    if not token:
        sys.exit("חסר ANOVA_TOKEN (הטוקן שיצרת באפליקציה של אנובה)")
    return f"{WS_URL}?token={token}&supportedAccessories=APC"


async def watch(tr):
    backoff = 5
    while True:
        try:
            async with websockets.connect(ws_url(), ping_interval=30) as ws:
                log("מחובר ל-Anova")
                backoff = 5

                async def ticker():
                    while True:
                        await asyncio.sleep(tr.args.tick)
                        tr.evaluate()
                        tr.save()

                t = asyncio.create_task(ticker())
                try:
                    async for raw in ws:
                        tr.handle(raw)
                finally:
                    t.cancel()
        except Exception as e:
            log("החיבור נפל:", type(e).__name__, e)
        tr.evaluate()
        tr.save()
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 120)


async def once(tr):
    connected = False
    try:
        async with websockets.connect(ws_url()) as ws:
            connected = True
            end = time.time() + tr.args.listen
            while end - time.time() > 0:
                try:
                    raw = await asyncio.wait_for(ws.recv(), end - time.time())
                except asyncio.TimeoutError:
                    break
                tr.handle(raw)
    except Exception as e:
        log("החיבור נכשל:", type(e).__name__, e)
    tr.evaluate()
    tr.report_setup(connected)
    tr.report_shape()
    tr.save()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--once", action="store_true", help="בדיקה אחת ויציאה (ל-cron / GitHub Actions)")
    p.add_argument("--listen", type=int, default=25, help="כמה שניות להאזין ב-once (ברירת מחדל 25)")
    p.add_argument("--stale", type=int, default=300, help="אחרי כמה שניות בלי עדכון להתריע (300)")
    p.add_argument("--drop", type=float, default=3.0, help="כמה מעלות מתחת ליעד נחשב תקלה (3)")
    p.add_argument("--low-minutes", type=float, default=5, help="כמה דקות מתחת ליעד לפני התראה (5)")
    p.add_argument("--state-file", help="קובץ לשמירת מצב בין הרצות (חובה ב-once)")
    p.add_argument("--test", action="store_true", help="שולח התראת ניסיון לטלפון ויוצא")
    p.add_argument("--tick", type=float, default=15, help=argparse.SUPPRESS)
    p.add_argument("--debug", action="store_true", help="מדפיס את ההודעות הגולמיות מהמכשיר")
    p.add_argument("--dry-run", action="store_true", help="לא שולח לטלפון, רק מדפיס")
    args = p.parse_args()
    if args.once and not args.state_file:
        p.error("--once דורש --state-file")
    tr = Tracker(args)
    if args.test:
        tr.alert("test", "✅ בדיקה", "אם קיבלת את זה - ההתראות עובדות", priority=3)
        return
    try:
        asyncio.run(once(tr) if args.once else watch(tr))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
