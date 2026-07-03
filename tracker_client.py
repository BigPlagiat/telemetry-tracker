#!/usr/bin/env python3
"""
Telemetry tracker client (Etappe 2).

Flow:
    GPS (AT+CGPSINFO) --> local SQLite queue --> MQTT publish (QoS 1)
    Rows are ONLY deleted after the broker confirms delivery (on_publish/PUBACK).

Durability model:
    SQLite is the safety anchor, not MQTT session state. Every fix is persisted
    to disk before any network attempt. paho's in-flight state lives in RAM only
    and is lost on reboot, so on startup we reset any still-"inflight" rows back
    to "pending" and re-send them. The DB writer is idempotent on
    (tracker_id, fix_time), so re-sends after an LTE outage or reboot never
    create duplicates.

Tested against: paho-mqtt 2.x (CallbackAPIVersion.VERSION2), Python 3.9+.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sqlite3
import threading
import time
from configparser import ConfigParser
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import paho.mqtt.client as mqtt
from paho.mqtt.client import CallbackAPIVersion, MQTTMessageInfo
from paho.mqtt.enums import MQTTErrorCode

try:
    import serial  # pyserial
except ImportError:  # allow --selftest without hardware libs
    serial = None

log = logging.getLogger("tracker")

KNOTS_TO_KMH = 1.852
DEFAULT_CONFIG = os.environ.get("TELEMETRY_CONFIG", "/etc/telemetry-tracker/config.ini")


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
@dataclass
class Config:
    # broker
    host: str
    port: int
    username: str
    password: str
    client_id: str
    keepalive: int
    # tracker
    tracker_id: str
    # gps
    serial_port: str
    baudrate: int
    poll_interval_s: float
    enable_on_start: bool
    at_timeout_s: float
    # queue
    db_path: str
    batch_max: int
    publish_interval_s: float

    @property
    def topic(self) -> str:
        return f"telemetry/{self.tracker_id}/gps"

    @property
    def status_topic(self) -> str:
        return f"telemetry/{self.tracker_id}/status"


def load_config(path: str) -> Config:
    cp = ConfigParser()
    if not cp.read(path):
        raise FileNotFoundError(f"config not readable: {path}")

    # Secret precedence: env var overrides file (systemd EnvironmentFile pattern).
    password = os.environ.get("TELEMETRY_MQTT_PASSWORD", cp.get("broker", "password", fallback=""))
    if not password:
        raise ValueError("MQTT password missing (config [broker] password or $TELEMETRY_MQTT_PASSWORD)")

    tracker_id = cp.get("tracker", "tracker_id")
    username = cp.get("broker", "username", fallback=tracker_id)
    # ACL is telemetry/%u/# -> the topic tracker_id MUST equal the MQTT username.
    if tracker_id != username:
        log.warning("tracker_id (%s) != mqtt username (%s); publish will be ACL-denied "
                    "(topic uses %%u = username)", tracker_id, username)

    return Config(
        host=cp.get("broker", "host"),
        port=cp.getint("broker", "port", fallback=8883),
        username=username,
        password=password,
        client_id=cp.get("broker", "client_id", fallback=tracker_id),
        keepalive=cp.getint("broker", "keepalive", fallback=60),
        tracker_id=tracker_id,
        serial_port=cp.get("gps", "serial_port", fallback="/dev/ttyUSB2"),
        baudrate=cp.getint("gps", "baudrate", fallback=115200),
        poll_interval_s=cp.getfloat("gps", "poll_interval_s", fallback=5.0),
        enable_on_start=cp.getboolean("gps", "enable_on_start", fallback=True),
        at_timeout_s=cp.getfloat("gps", "at_timeout_s", fallback=2.0),
        db_path=cp.get("queue", "db_path", fallback="/var/lib/telemetry-tracker/queue.db"),
        batch_max=cp.getint("queue", "batch_max", fallback=200),
        publish_interval_s=cp.getfloat("queue", "publish_interval_s", fallback=5.0),
    )


# --------------------------------------------------------------------------- #
# GPS: AT+CGPSINFO parsing
# --------------------------------------------------------------------------- #
@dataclass
class Fix:
    fix_time: str                 # ISO8601 UTC, e.g. 2026-07-03T10:15:42Z
    latitude: float
    longitude: float
    altitude_m: Optional[float] = None
    speed_kmh: Optional[float] = None
    course_deg: Optional[float] = None
    hdop: Optional[float] = None          # not provided by CGPSINFO (see note below)
    satellites: Optional[int] = None      # not provided by CGPSINFO

    def payload(self) -> dict:
        """JSON payload with optional None fields dropped."""
        return {k: v for k, v in asdict(self).items() if v is not None}


def _nmea_to_decimal(value: str, hemisphere: str) -> float:
    """ddmm.mmmm / dddmm.mmmm + N/S/E/W  ->  signed decimal degrees."""
    v = float(value)
    deg = int(v // 100)
    minutes = v - deg * 100
    dec = deg + minutes / 60.0
    if hemisphere in ("S", "W"):
        dec = -dec
    return round(dec, 7)


def parse_cgpsinfo(line: str) -> Optional[Fix]:
    """
    Parse a '+CGPSINFO: ...' line.

    Format: +CGPSINFO: <lat>,<N/S>,<lon>,<E/W>,<date ddmmyy>,<utc hhmmss.s>,
                        <alt m>,<speed knots>,<course deg>
    Returns None if there is no valid fix (empty fields).
    """
    if "+CGPSINFO:" not in line:
        return None
    body = line.split("+CGPSINFO:", 1)[1].strip()
    parts = [p.strip() for p in body.split(",")]
    if len(parts) < 9 or not parts[0] or not parts[2] or not parts[4] or not parts[5]:
        return None  # no fix

    lat = _nmea_to_decimal(parts[0], parts[1])
    lon = _nmea_to_decimal(parts[2], parts[3])

    date_s, time_s = parts[4], parts[5]           # ddmmyy , hhmmss(.s)
    dd, mm, yy = int(date_s[0:2]), int(date_s[2:4]), int(date_s[4:6])
    hh, mi, ss = int(time_s[0:2]), int(time_s[2:4]), int(float(time_s[4:]))
    dt = datetime(2000 + yy, mm, dd, hh, mi, ss, tzinfo=timezone.utc)
    fix_time = dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    def num(x: str) -> Optional[float]:
        return float(x) if x else None

    alt = num(parts[6])
    speed_kn = num(parts[7])
    course = num(parts[8])

    return Fix(
        fix_time=fix_time,
        latitude=lat,
        longitude=lon,
        altitude_m=round(alt, 1) if alt is not None else None,
        speed_kmh=round(speed_kn * KNOTS_TO_KMH, 1) if speed_kn is not None else None,
        course_deg=round(course, 1) if course is not None else None,
    )


class GpsReader:
    """Polls the modem's AT port for CGPSINFO. Reconnects the serial port on error."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._ser = None

    def _open(self):
        if serial is None:
            raise RuntimeError("pyserial not installed")
        self._ser = serial.Serial(self.cfg.serial_port, self.cfg.baudrate,
                                  timeout=self.cfg.at_timeout_s)
        if self.cfg.enable_on_start:
            self._at("AT+CGPS=1")  # harmless if already on

    def _at(self, cmd: str) -> list[str]:
        assert self._ser is not None
        self._ser.reset_input_buffer()
        self._ser.write((cmd + "\r\n").encode())
        deadline = time.monotonic() + self.cfg.at_timeout_s
        lines: list[str] = []
        while time.monotonic() < deadline:
            raw = self._ser.readline()
            if not raw:
                continue
            txt = raw.decode(errors="ignore").strip()
            if txt:
                lines.append(txt)
            if txt in ("OK", "ERROR"):
                break
        return lines

    def read_fix(self) -> Optional[Fix]:
        """One poll. Returns a Fix or None. Never raises for a missing fix."""
        if self._ser is None:
            self._open()
        try:
            for line in self._at("AT+CGPSINFO"):
                fix = parse_cgpsinfo(line)
                if fix:
                    return fix
            return None
        except (OSError, serial.SerialException) as exc:  # type: ignore[union-attr]
            log.warning("serial error, will reopen: %s", exc)
            self.close()
            return None

    def close(self):
        if self._ser is not None:
            try:
                self._ser.close()
            finally:
                self._ser = None


# --------------------------------------------------------------------------- #
# SQLite queue
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS gps_queue (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    fix_time    TEXT    NOT NULL,
    latitude    REAL    NOT NULL,
    longitude   REAL    NOT NULL,
    altitude_m  REAL,
    speed_kmh   REAL,
    course_deg  REAL,
    hdop        REAL,
    satellites  INTEGER,
    inflight    INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);
-- Local de-dup: identical fix_time is inserted only once (server is also idempotent).
CREATE UNIQUE INDEX IF NOT EXISTS ux_gps_fix_time ON gps_queue(fix_time);
CREATE INDEX IF NOT EXISTS ix_gps_pending ON gps_queue(inflight, id);
"""

_FIELDS = ("id", "fix_time", "latitude", "longitude",
           "altitude_m", "speed_kmh", "course_deg", "hdop", "satellites")


class Queue:
    """Thread-safe SQLite queue. One connection guarded by a single lock."""

    def __init__(self, db_path: str):
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(db_path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL;")
            # NORMAL + WAL: at most the very last fix can be lost on a hard power
            # cut; no corruption. Use FULL for stricter durability at some I/O cost.
            self._db.execute("PRAGMA synchronous=NORMAL;")
            self._db.executescript(SCHEMA)
            # Recover from an unclean shutdown: nothing is truly "inflight" anymore.
            n = self._db.execute("UPDATE gps_queue SET inflight=0 WHERE inflight=1").rowcount
            self._db.commit()
            if n:
                log.info("recovered %d inflight row(s) -> pending", n)

    def enqueue(self, fix: Fix) -> None:
        with self._lock:
            self._db.execute(
                "INSERT OR IGNORE INTO gps_queue "
                "(fix_time,latitude,longitude,altitude_m,speed_kmh,course_deg,hdop,satellites) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (fix.fix_time, fix.latitude, fix.longitude, fix.altitude_m,
                 fix.speed_kmh, fix.course_deg, fix.hdop, fix.satellites),
            )
            self._db.commit()

    def claim_batch(self, limit: int) -> list[sqlite3.Row]:
        """Atomically take up to `limit` pending rows and mark them inflight."""
        with self._lock:
            rows = self._db.execute(
                f"SELECT {','.join(_FIELDS)} FROM gps_queue "
                "WHERE inflight=0 ORDER BY id LIMIT ?", (limit,)
            ).fetchall()
            if rows:
                ids = [r["id"] for r in rows]
                self._db.execute(
                    f"UPDATE gps_queue SET inflight=1 WHERE id IN ({','.join('?' * len(ids))})",
                    ids,
                )
                self._db.commit()
            return rows

    def ack(self, ids: list[int]) -> None:
        """Delete confirmed rows (called from on_publish after PUBACK)."""
        if not ids:
            return
        with self._lock:
            self._db.execute(
                f"DELETE FROM gps_queue WHERE id IN ({','.join('?' * len(ids))})", ids
            )
            self._db.commit()

    def release(self, ids: list[int]) -> None:
        """Return rows to pending (publish failed before hand-off to broker)."""
        if not ids:
            return
        with self._lock:
            self._db.execute(
                f"UPDATE gps_queue SET inflight=0 WHERE id IN ({','.join('?' * len(ids))})", ids
            )
            self._db.commit()

    def pending_count(self) -> int:
        with self._lock:
            return self._db.execute("SELECT COUNT(*) FROM gps_queue").fetchone()[0]

    def close(self):
        with self._lock:
            self._db.close()


def _row_to_payload(row: sqlite3.Row) -> dict:
    d = {k: row[k] for k in _FIELDS if k != "id" and row[k] is not None}
    return d


# --------------------------------------------------------------------------- #
# MQTT publisher
# --------------------------------------------------------------------------- #
class Publisher:
    def __init__(self, cfg: Config, queue: Queue):
        self.cfg = cfg
        self.queue = queue
        self._map_lock = threading.Lock()      # guards inflight_mids
        self._inflight_mids: dict[int, list[int]] = {}  # mqtt mid -> [row ids]
        self._connected = threading.Event()
        self._wake = threading.Event()         # nudges the flush loop
        self._stop = threading.Event()

        c = mqtt.Client(
            CallbackAPIVersion.VERSION2,
            client_id=cfg.client_id,
            clean_session=False,               # persistent session (stable client_id required)
            protocol=mqtt.MQTTv311,
        )
        c.username_pw_set(cfg.username, cfg.password)
        c.tls_set()                            # system CA store; LE cert is publicly trusted
        c.reconnect_delay_set(min_delay=1, max_delay=120)
        # Last will: broker marks us offline if the connection drops unexpectedly.
        c.will_set(cfg.status_topic, json.dumps({"state": "offline"}), qos=1, retain=True)
        c.on_connect = self._on_connect
        c.on_disconnect = self._on_disconnect
        c.on_publish = self._on_publish
        self.client = c

    # -- callbacks (run in the paho network-loop thread) -- #
    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.error("connect refused: %s", reason_code)
            return
        log.info("connected to %s:%d as %s", self.cfg.host, self.cfg.port, self.cfg.username)
        client.publish(self.cfg.status_topic, json.dumps({"state": "online"}), qos=1, retain=True)
        self._connected.set()
        self._wake.set()  # flush whatever accumulated during the outage

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        self._connected.clear()
        log.warning("disconnected (%s); paho will auto-reconnect", reason_code)

    def _on_publish(self, client, userdata, mid, reason_code, properties):
        with self._map_lock:
            ids = self._inflight_mids.pop(mid, None)
        if ids:
            self.queue.ack(ids)              # confirmed by broker -> safe to delete
            log.debug("ack mid=%s rows=%d", mid, len(ids))

    # -- flush loop (own thread) -- #
    def _flush_once(self) -> None:
        while not self._stop.is_set() and self.client.is_connected():
            rows = self.queue.claim_batch(self.cfg.batch_max)
            if not rows:
                return
            ids = [r["id"] for r in rows]
            payloads = [_row_to_payload(r) for r in rows]
            body = json.dumps(payloads[0] if len(payloads) == 1 else payloads)

            # Register the mid BEFORE on_publish can fire: hold the map lock across
            # publish() + registration. on_publish() also takes _map_lock, so it
            # cannot pop a mid we haven't stored yet (closes the documented race).
            with self._map_lock:
                info: MQTTMessageInfo = self.client.publish(self.cfg.topic, body, qos=1)
                if info.rc != MQTTErrorCode.MQTT_ERR_SUCCESS:
                    self.queue.release(ids)
                    log.warning("publish rejected rc=%s; released %d row(s)", info.rc, len(ids))
                    return
                self._inflight_mids[info.mid] = ids
            log.debug("published mid=%s rows=%d", info.mid, len(ids))

    def run_flush_loop(self):
        while not self._stop.is_set():
            self._wake.wait(timeout=self.cfg.publish_interval_s)
            self._wake.clear()
            if self.client.is_connected():
                try:
                    self._flush_once()
                except Exception:  # never let the loop die
                    log.exception("flush error")

    def notify_new_fix(self):
        self._wake.set()

    def start(self):
        self.client.connect_async(self.cfg.host, self.cfg.port, self.cfg.keepalive)
        self.client.loop_start()

    def stop(self):
        self._stop.set()
        self._wake.set()
        try:
            self.client.publish(self.cfg.status_topic, json.dumps({"state": "offline"}),
                                qos=1, retain=True)
            time.sleep(0.2)
        finally:
            self.client.loop_stop()
            self.client.disconnect()


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def run(cfg: Config):
    queue = Queue(cfg.db_path)
    publisher = Publisher(cfg, queue)
    reader = GpsReader(cfg)
    stop = threading.Event()

    def _shutdown(signum, _frame):
        log.info("signal %s -> shutting down", signum)
        stop.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    log.info("startup: %d row(s) already queued", queue.pending_count())
    publisher.start()

    flush_thread = threading.Thread(target=publisher.run_flush_loop, name="flush", daemon=True)
    flush_thread.start()

    try:
        while not stop.is_set():
            fix = reader.read_fix()
            if fix:
                queue.enqueue(fix)
                publisher.notify_new_fix()
                log.debug("fix %s (%.6f,%.6f)", fix.fix_time, fix.latitude, fix.longitude)
            else:
                log.debug("no GPS fix yet")
            stop.wait(cfg.poll_interval_s)
    finally:
        reader.close()
        publisher.stop()
        queue.close()
        log.info("stopped")


def _selftest():
    """Parser sanity check without hardware. Run: python3 tracker_client.py --selftest"""
    sample = "+CGPSINFO: 3113.343286,N,12121.234064,E,030726,101542.0,44.1,12.0,90.0"
    fix = parse_cgpsinfo(sample)
    assert fix is not None
    assert fix.fix_time == "2026-07-03T10:15:42Z", fix.fix_time
    assert abs(fix.latitude - 31.2223881) < 1e-6, fix.latitude
    assert abs(fix.longitude - 121.3538) < 1e-3, fix.longitude
    assert abs(fix.speed_kmh - 22.2) < 0.1, fix.speed_kmh  # 12 kn * 1.852
    assert parse_cgpsinfo("+CGPSINFO: ,,,,,,,,") is None
    print("selftest OK:", json.dumps(fix.payload()))


def main():
    logging.basicConfig(
        level=os.environ.get("TELEMETRY_LOGLEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    import sys
    if "--selftest" in sys.argv:
        _selftest()
        return
    cfg = load_config(DEFAULT_CONFIG)
    run(cfg)


if __name__ == "__main__":
    main()
