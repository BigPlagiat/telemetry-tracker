# Telemetry tracker client — Etappe 2

GPS fix → SQLite queue → MQTT (QoS 1, `clean_session=False`).
Rows are deleted **only** after the broker's PUBACK. Survives LTE outages + reboots
because SQLite is the durability anchor (paho in-flight state is RAM-only).

## Install on tracker01

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin telemetry
sudo usermod -aG dialout telemetry                      # access to /dev/ttyUSB2

sudo apt install python3-paho-mqtt python3-serial       # or: pip install paho-mqtt pyserial
sudo install -d /opt/telemetry-tracker
sudo install -m 0755 tracker_client.py /opt/telemetry-tracker/

sudo install -d /etc/telemetry-tracker
sudo install -m 0640 -o root -g telemetry config.example.ini /etc/telemetry-tracker/config.ini

# Secret separate from config, root-only:
echo 'TELEMETRY_MQTT_PASSWORD=CHANGE_ME' | sudo tee /etc/telemetry-tracker/secrets.env >/dev/null
sudo chmod 600 /etc/telemetry-tracker/secrets.env

sudo install -m 0644 telemetry-tracker.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now telemetry-tracker.service
journalctl -u telemetry-tracker -f
```

Parser smoke test (no hardware): `python3 tracker_client.py --selftest`

## Verify end-to-end
On the server, watch arrivals:
```bash
mosquitto_sub -h mqtt.straw-verbio.de -p 8883 --capath /etc/ssl/certs \
  -u <admin_user> -P <pw> -t 'telemetry/tracker01/#' -v
```
Then pull the LTE cable for a minute → queue grows → reconnect → backlog flushes as a
JSON array; server dedups on `(tracker_id, fix_time)`.

## Notes / assumptions
- **CGPSINFO has no HDOP/satellites.** Those payload fields stay absent. To populate
  them, switch the AT command to `AT+CGNSSINFO` (returns PDOP/HDOP/VDOP + SV counts)
  and extend `parse_cgpsinfo`.
- Self-contained GPS reader is included (assumes `/dev/ttyUSB2`, GPS enabled via
  `AT+CGPS=1`). If you prefer your existing `gps.py`, replace `GpsReader.read_fix()`
  with a call into it — it just needs to return a `Fix`.
- `tracker_id` must equal the MQTT username (ACL `telemetry/%u/#`).
- SQLite: WAL + `synchronous=NORMAL` → worst case one lost fix on hard power cut, no
  corruption. Set `FULL` for stricter durability. (SD-card/power-loss hardening is the
  separate server-rebuild task.)
- CAN/ISOBUS later: add a second table + `telemetry/<id>/can` topic; the queue/publish
  machinery is reusable as-is.
```
