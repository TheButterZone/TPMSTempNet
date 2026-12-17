#!/usr/bin/env python
# Copyright 2016-2024 Matthew Wall
# 
# Modified 2026 by TheButterZone for TPMSTempNet:
# - Replaced all weather stations with universal TPMS packet class
# - Embedded TPMS estimator with median-centered cluster consensus filtering
# - Added integer quantization bypass and dual-extremity outlier rejection
# - Configured foreground terminal stdout streaming of estimator operation
# - Centralized optimized multi-frequency rtl_433 parameters into DEFAULT_CMD for zero-config deployment
# 
# Distributed under the terms of the GNU Public License (GPLv3)

from __future__ import with_statement
from calendar import timegm
try:
    # Python 3
    import queue
except ImportError:
    # Python 2:
    import Queue as queue
import copy
import fnmatch
import os
import re
import statistics
import subprocess
import threading
import time

try:
    import cjson as json
    setattr(json, 'dumps', json.encode)
    setattr(json, 'loads', json.decode)
except (ImportError, AttributeError):
    try:
        import simplejson as json
    except ImportError:
        import json

import weewx.drivers
import weewx.units
from weeutil.weeutil import tobool

try:
    # New-style weewx logging
    import weeutil.logger
    import logging
    log = logging.getLogger(__name__)

    def logdbg(msg):
        log.debug(msg)

    def loginf(msg):
        log.info(msg)

    def logerr(msg):
        log.error(msg)

except ImportError:
    # Old-style weewx logging
    import syslog

    def logmsg(level, msg):
        syslog.syslog(level, 'sdr: %s: %s' %
                      (threading.currentThread().getName(), msg))

    def logdbg(msg):
        logmsg(syslog.LOG_DEBUG, msg)

    def loginf(msg):
        logmsg(syslog.LOG_INFO, msg)

    def logerr(msg):
        logmsg(syslog.LOG_ERR, msg)

# --- DRIVER CONSTANTS & CONFIGURATION ---
DRIVER_NAME = 'SDR'
DRIVER_VERSION = '1.2.6-TPMS'
DEFAULT_CMD = '/usr/local/bin/rtl_433 -M utc -F json -f 315M -f 433.92M -H 15 -s 1024k -g 42.1 -R 0 -R 59 -R 60 -R 82 -R 88 -R 89 -R 90 -R 95 -R 110 -R 123 -R 140 -R 156 -R 168 -R 180 -R 186 -R 201 -R 203 -R 208 -R 212 -R 225 -R 226 -R 241 -R 248 -R 252 -R 257 -R 275 -R 295 -R 298 -R 299 -R 321 -R 322 -R 328 -R 343 -R 352 -R 354 -R 355 -R 362 -R 365 -R 378 -R 380 -R 381'

def loader(config_dict, _):
    return SDRDriver(**config_dict[DRIVER_NAME])

def confeditor_loader():
    return SDRConfigurationEditor()

class AsyncReader(threading.Thread):

    def __init__(self, fd, queue, label):
        threading.Thread.__init__(self)
        self._fd = fd
        self._queue = queue
        self._running = False
        self.daemon = True
        self.name = label

    def run(self):
        logdbg("start async reader for %s" % self.name)
        self._running = True
        for line in self._fd:
            if line:
                self._queue.put(line)
            if not self._running:
                break

    def stop_running(self):
        self._running = False


class ProcManager(object):
    TS = re.compile(r'^\d\d\d\d-\d\d-\d\d \d\d:\d\d:\d\d[\s]+')

    def __init__(self):
        self._cmd = None
        self._process = None
        self.stdout_queue = queue.Queue()
        self.stdout_reader = None
        self.stderr_queue = queue.Queue()
        self.stderr_reader = None

    def startup(self, cmd, path=None, ld_library_path=None):
        self._cmd = cmd
        loginf("startup process '%s'" % self._cmd)
        env = os.environ.copy()
        if path:
            env['PATH'] = path + ':' + env['PATH']
        if ld_library_path:
            env['LD_LIBRARY_PATH'] = ld_library_path
        try:
            self._process = subprocess.Popen(cmd.split(' '),
                                             env=env,
                                             stdout=subprocess.PIPE,
                                             stderr=subprocess.PIPE)
            self.stdout_reader = AsyncReader(
                self._process.stdout, self.stdout_queue, 'stdout-thread')
            self.stdout_reader.start()
            self.stderr_reader = AsyncReader(
                self._process.stderr, self.stderr_queue, 'stderr-thread')
            self.stderr_reader.start()
        except (OSError, ValueError) as e:
            raise weewx.WeeWxIOError("failed to start process '%s': %s" %
                                     (cmd, e))

    def shutdown(self):
        loginf('shutdown process %s' % self._cmd)
        self._process.kill()
        logdbg("close stdout")
        self._process.stdout.close()
        logdbg("close stderr")
        self._process.stderr.close()
        logdbg('shutdown %s' % self.stdout_reader.getName())
        self.stdout_reader.stop_running()
        self.stdout_reader.join(0.5)
        logdbg('shutdown %s' % self.stderr_reader.getName())
        self.stderr_reader.stop_running()
        self.stderr_reader.join(0.5)
        if self._process.poll() is None:
            logerr('process did not respond to kill, shutting down anyway')
        self._process = None
        if self.stdout_reader.is_alive():
            loginf('timed out waiting for %s' % self.stdout_reader.getName())
        self.stdout_reader = None
        if self.stderr_reader.is_alive():
            loginf('timed out waiting for %s' % self.stderr_reader.getName())
        self.stderr_reader = None
        loginf('shutdown complete')

    def running(self):
        return self._process.poll() is None

    def get_stderr(self):
        lines = []
        while not self.stderr_queue.empty():
            lines.append(self.stderr_queue.get().decode())
        return lines

    def get_stdout(self):
        lines = []
        while self.running():
            try:
                # Fetch the output line. For it to be searched, Python 3
                # requires that it be decoded to unicode. Decoding does no
                # harm under Python 2:
                line = self.stdout_queue.get(True, 3).decode()
                m = ProcManager.TS.search(line)
                if m and lines:
                    yield lines
                    lines = []
                lines.append(line)
            except queue.Empty:
                yield lines
                lines = []
        yield lines


class Packet:

    def __init__(self):
        pass

    @staticmethod
    def parse_json(obj):
        return None

    TS_PATTERN = re.compile(r'(\d\d\d\d-\d\d-\d\d \d\d:\d\d:\d\d)')

    @staticmethod
    def parse_time(line):
        ts = None
        try:
            m = Packet.TS_PATTERN.search(line)
            if m:
                utc = time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
                ts = timegm(utc)
        except Exception as e:
            logerr("parse timestamp failed for '%s': %s" % (line, e))
        return ts

    @staticmethod
    def get_float(obj, key_):
        if key_ in obj and obj[key_] is not None:
            try:
                return float(obj[key_])
            except (ValueError, TypeError):
                pass
        return None

    @staticmethod
    def add_identifiers(pkt, sensor_id='', packet_type=''):
        packet = dict()
        if 'dateTime' in pkt:
            packet['dateTime'] = pkt.pop('dateTime', 0)
        if 'usUnits' in pkt:
            packet['usUnits'] = pkt.pop('usUnits', 0)
        for n in pkt:
            packet["%s.%s.%s" % (n, sensor_id, packet_type)] = pkt[n]
        return packet


class UniversalTPMSPacket(Packet):
    @classmethod
    def parse_json(cls, obj):
        if not isinstance(obj, dict):
            return None

        # We ensure it's either explicitly marked as TPMS or it at least has temperature_C
        if obj.get('type') != 'TPMS' and 'temperature_C' not in obj:
            return None

        pkt = dict()
        raw_time = obj.get('time')
        parsed_ts = Packet.parse_time(raw_time) if isinstance(raw_time, str) and raw_time.strip() else None
        pkt['dateTime'] = parsed_ts if parsed_ts is not None else int(time.time())
        pkt['usUnits'] = weewx.METRICWX

        temp_c = Packet.get_float(obj, 'temperature_C')

        # Sanity Filter: Discard missing readings or values outside plausible physical bounds (-30°C to 80°C)
        if temp_c is None or not (-30.0 <= temp_c <= 80.0):
            return None

        pkt['temperature'] = temp_c

        # Extract metadata for ephemeral terminal inspection (not saved to logs/disk/cloud)
        raw_id = obj.get('id')
        sensor_id = str(raw_id).strip() if raw_id is not None and not isinstance(raw_id, (dict, list)) and str(raw_id).strip() else ''
        raw_model = obj.get('model')
        model_name = str(raw_model).strip() if isinstance(raw_model, str) and raw_model.strip() else 'Unknown TPMS'

        # Pass hardware ID and model so TPMSAmbientEstimator can isolate physical sensors
        pkt['tpms_id'] = sensor_id
        pkt['tpms_model'] = model_name

        # Hardcode the aliased identifier 'sane' and class name 'UniversalTPMSPacket'
        # to match `outTemp = temperature.sane.UniversalTPMSPacket` in weewx.conf
        pkt = Packet.add_identifiers(pkt, 'sane', 'UniversalTPMSPacket')
        return pkt

# List every TPMS model base identifier string rtl_433 outputs
supported_tpms_models = [
    "Steelmate", "Schrader", "Citroen", "Toyota", "Ford", "Renault",
    "PMV-107J", "Jansite", "Elantra2012", "Abarth", "Hyundai",
    "SolarTPMS", "Porsche", "AVE", "TyreGuard", "Kia", "EezTire",
    "Nissan", "BMW", "Airpuxem", "TRW", "GearHive", "SmarTire",
    "iMars", "Sprinter", "Sefis", "Jeep", "Honda"
]

# Dynamically create and register a packet class for each one
for model_name in supported_tpms_models:
    class_name = model_name.replace('-', '') + "TPMSPacket"
    globals()[class_name] = type(class_name, (UniversalTPMSPacket,), {'IDENTIFIER': model_name})


class PacketFactory(object):

    KNOWN_PACKETS = []

    @staticmethod
    def known_packets():
        if not PacketFactory.KNOWN_PACKETS:
            import sys, inspect
            objs = inspect.getmembers(sys.modules[__name__], inspect.isclass)
            for name, obj in objs:
                if hasattr(obj, 'IDENTIFIER'):
                    PacketFactory.KNOWN_PACKETS.append(obj)
        return PacketFactory.KNOWN_PACKETS

    @staticmethod
    def create(lines):
        # return a list of packets from the specified lines
        while lines:
            pkt = None
            if lines[0].startswith('{'):
                pkt = PacketFactory.parse_json(lines)
                if pkt is None:
                    logdbg("punt unrecognized line '%s'" % lines[0])
                lines.pop(0)
            else:
                lines.pop(0)
            if pkt is not None:
                yield pkt

    @staticmethod
    def parse_json(lines):
        try:
            obj = json.loads(lines[0])
            if isinstance(obj, dict) and isinstance(obj.get('model'), str) and obj['model'].strip():
                model_str = obj['model']
                for parser in PacketFactory.known_packets():
                    if model_str.find(parser.IDENTIFIER) >= 0:
                        return parser.parse_json(obj)
                logdbg("parse_json: unknown model %s" % model_str)
        except (ValueError, TypeError, AttributeError) as e:
            logdbg("parse_json failed: %s" % e)
        return None


class SDRConfigurationEditor(weewx.drivers.AbstractConfEditor):
    @property
    def default_stanza(self):
        return """
[SDR]
    # This section is for the software-defined radio driver.

    # The driver to use
    driver = user.sdr

    # How to invoke the rtl_433 command
#    cmd = %s
""" % DEFAULT_CMD


class EstimatorDecision(object):
    """Explicit outcome from TPMSAmbientEstimator:
    - action='estimate': valid ambient value (fresh or bounded hold)
    - action='discard': invalid/rejected packet; do not emit a WeeWX loop packet
    """

    def __init__(self, action, ambient=None, is_hold=False, reason=''):
        self.action = action
        self.ambient = ambient
        self.is_hold = is_hold
        self.reason = reason


class TPMSAmbientEstimator(object):
    """Corroborates readings across distinct TPMS sensors while filtering spikes and outliers."""

    def __init__(self,
                 max_age=3600,
                 quarantine_sec=7200,
                 max_rate=0.11,
                 dwell_sec=0,
                 hold_sec=1800,
                 min_valid_temp=0.0,
                 max_valid_temp=46.0,
                 probation_hits=1,
                 probation_span_sec=0,
                 max_probation_spread=99.0,
                 max_probation_trend=99.0,
                 min_initial_sensors=2,
                 max_step_rate_per_min=0.5,
                 cluster_window=2.5,
                 ambient_ref_ttl_sec=1800,
                 max_ambient_divergence=3.5,
                 max_two_sensor_diff=3.5,
                 probation_ambient_tolerance=2.0,
                 consensus_max_age_sec=1800,
                 max_consensus_spread_sec=900,
                 pending_corroboration_sec=180.0,
                 correlation_window_sec=180.0,
                 correlation_delta_tol=0.6,
                 correlation_min_matches=3,
                 max_delta_history=120,
                 max_probation_history=180,
                 common_mode_min_sensors=3,
                 common_mode_window_sec=240.0,
                 clock_fn=None):
        self.max_age = int(max_age)
        self.quarantine_sec = int(quarantine_sec)
        self.max_rate = float(max_rate)
        self.dwell_sec = int(dwell_sec)
        self.hold_sec = int(hold_sec)
        self.min_valid_temp = float(min_valid_temp)
        self.max_valid_temp = float(max_valid_temp)
        self.probation_hits = max(1, int(probation_hits))
        self.probation_span_sec = max(0, int(probation_span_sec))
        self.max_probation_spread = float(max_probation_spread)
        self.max_probation_trend = float(max_probation_trend)
        self.min_initial_sensors = max(1, int(min_initial_sensors))
        self.max_step_rate_per_min = float(max_step_rate_per_min)
        self.cluster_window = float(cluster_window)
        self.ambient_ref_ttl_sec = int(ambient_ref_ttl_sec)
        self.max_ambient_divergence = float(max_ambient_divergence)
        self.max_two_sensor_diff = float(max_two_sensor_diff)
        self.probation_ambient_tolerance = float(probation_ambient_tolerance)
        self.consensus_max_age_sec = int(consensus_max_age_sec)
        self.max_consensus_spread_sec = int(max_consensus_spread_sec)
        self.pending_corroboration_sec = float(pending_corroboration_sec)
        self.correlation_window_sec = float(correlation_window_sec)
        self.correlation_delta_tol = float(correlation_delta_tol)
        self.correlation_min_matches = max(1, int(correlation_min_matches))
        self.max_delta_history = max(20, int(max_delta_history))
        self.max_probation_history = max(30, int(max_probation_history))
        self.common_mode_min_sensors = max(3, int(common_mode_min_sensors))
        self.common_mode_window_sec = float(common_mode_window_sec)
        self._clock_fn = clock_fn or time.monotonic

        self.sensors = {}
        self.last_ambient_val = None
        self.last_ambient_ts = None
        self.last_obs_ts = None
        self.last_obs_mono = None
        self.last_ref_val = None
        self.last_ref_obs_mono = None
        self.last_global_pkt_ts = None
        self._last_mono_ts = None

        # Per-sensor event list: (obs_id, mono_ts, event_ts, val, signed_delta, eligible_for_corr)
        self._recent_sensor_events = {}
        self._next_obs_id = 1
        # Maps sorted pair (k1, k2) -> dict of {obs_id_a: matched_obs_id_b} (unique pairs only)
        self._matched_event_pairs = {}
        self._correlated_groups = []
        # Pending suspicious transitions on trusted sensors waiting for common-mode corroboration
        self._pending_anomalies = {}

    def _next_mono(self, event_ts):
        try:
            m = float(self._clock_fn())
        except Exception:
            m = float(event_ts)
        if self._last_mono_ts is not None and m < self._last_mono_ts:
            m = self._last_mono_ts
        self._last_mono_ts = m
        return m

    @staticmethod
    def make_sensor_key(model_name, tpms_id):
        norm_model = str(model_name).strip() if model_name else 'Unknown'
        norm_id = str(tpms_id).strip() if tpms_id is not None and str(tpms_id).strip() else None
        if norm_id is None:
            return None
        return "%s:%s" % (norm_model, norm_id)

    def _is_within_climate_bounds(self, temp_c):
        return self.min_valid_temp <= temp_c <= self.max_valid_temp

    def _active_ambient_ref(self, mono_now):
        # Anchored to monotonic reception age of actual accepted observations, not repeated calculations
        if self.last_ref_val is None or self.last_ref_obs_mono is None:
            return None
        if (mono_now - self.last_ref_obs_mono) > self.ambient_ref_ttl_sec:
            return None
        return self.last_ref_val

    def _agrees_with_ambient(self, temp_c, mono_now, tolerance=None):
        tol = self.probation_ambient_tolerance if tolerance is None else tolerance
        ref = self._active_ambient_ref(mono_now)
        if ref is None:
            return True
        return abs(temp_c - ref) <= tol

    def _new_sensor_state(self, sensor_key, model_name, sensor_id, current_val, now, mono_now):
        return {
            'key': sensor_key,
            'model': model_name,
            'id': sensor_id,
            'first_seen': now,
            'first_seen_mono': mono_now,
            'last_raw_ts': now,
            'last_raw_mono': mono_now,
            'last_raw_val': current_val,
            'min_val': current_val,
            'min_mono': mono_now,
            'hits': 1,
            'probation_history': [(mono_now, now, current_val)],
            'trusted': True,
            'last_accepted_val': current_val,
            'last_accepted_ts': now,
            'last_accepted_mono': mono_now,
            'quarantined_until_mono': 0.0,
            'cool_streak': 0,
        }

    def _purge_stale_state(self, mono_now):
        cutoff = mono_now - max(float(self.max_age), float(self.correlation_window_sec) * 4.0, 1800.0)
        valid_obs_ids = set()

        for key in list(self._recent_sensor_events.keys()):
            state = self.sensors.get(key)
            if state is None or (mono_now - state['last_raw_mono']) > self.max_age:
                del self._recent_sensor_events[key]
                self._pending_anomalies.pop(key, None)
                continue
            trimmed = [ev for ev in self._recent_sensor_events[key] if ev[1] >= cutoff]
            if len(trimmed) > self.max_delta_history:
                trimmed = trimmed[-self.max_delta_history:]
            if trimmed:
                self._recent_sensor_events[key] = trimmed
                for ev in trimmed:
                    valid_obs_ids.add(ev[0])
            else:
                del self._recent_sensor_events[key]

        # Expire pair matches whose supporting observations are no longer active
        for pair, matches in list(self._matched_event_pairs.items()):
            if pair[0] not in self.sensors or pair[1] not in self.sensors:
                del self._matched_event_pairs[pair]
                continue
            pruned = {
                oid_a: oid_b
                for oid_a, oid_b in matches.items()
                if oid_a in valid_obs_ids and oid_b in valid_obs_ids
            }
            if pruned:
                self._matched_event_pairs[pair] = pruned
            else:
                del self._matched_event_pairs[pair]

        # Rebuild diagnostic groups strictly from currently active pair counts
        groups = []
        for pair, matches in self._matched_event_pairs.items():
            if len(matches) >= self.correlation_min_matches:
                groups.append(f"{pair[0]}<->{pair[1]}(x{len(matches)})")
        self._correlated_groups = groups

    def _record_event_and_correlate(self, sensor_key, mono_now, now, val, signed_delta, eligible):
        obs_id = self._next_obs_id
        self._next_obs_id += 1
        ev = (obs_id, mono_now, now, val, signed_delta, bool(eligible))
        bucket = self._recent_sensor_events.setdefault(sensor_key, [])
        bucket.append(ev)
        if len(bucket) > self.max_delta_history:
            del bucket[:-self.max_delta_history]

        if not eligible or abs(signed_delta) < 0.2:
            return ev

        # Match distinct observation pairs within correlation_window_sec without reusing old B observations
        matched_peers = []
        for other_key, other_events in self._recent_sensor_events.items():
            if other_key == sensor_key:
                continue
            pair = tuple(sorted((sensor_key, other_key)))
            pair_map = self._matched_event_pairs.setdefault(pair, {})
            used_other_ids = set(pair_map.values())

            for o_id, o_mono, _, _, o_delta, o_elig in reversed(other_events):
                if not o_elig or o_id in used_other_ids:
                    continue
                if abs(o_mono - mono_now) <= self.correlation_window_sec:
                    same_sign = (signed_delta > 0 and o_delta > 0) or (signed_delta < 0 and o_delta < 0)
                    if same_sign and abs(abs(signed_delta) - abs(o_delta)) <= self.correlation_delta_tol:
                        # Key unique event pair by (id_smaller, id_larger) so neither side is double-counted
                        key_a = obs_id if sensor_key == pair[0] else o_id
                        key_b = o_id if sensor_key == pair[0] else obs_id
                        if key_a not in pair_map:
                            pair_map[key_a] = key_b
                            if len(pair_map) >= self.correlation_min_matches:
                                matched_peers.append((other_key, len(pair_map)))
                        break

        # Rebuild active groups and log diagnostic only when newly crossing threshold
        groups = []
        for pair, matches in self._matched_event_pairs.items():
            if len(matches) >= self.correlation_min_matches:
                groups.append(f"{pair[0]}<->{pair[1]}(x{len(matches)})")
        self._correlated_groups = groups

        if matched_peers:
            peer_desc = ", ".join(f"{p} (x{c})" for p, c in matched_peers)
            print(
                f"[TPMS CORRELATION DIAG] Distinct-pair thermal correlation for {sensor_key} "
                f"(Δ{signed_delta:+.1f}°C) with {peer_desc} [diagnostic only; non-authoritative].",
                flush=True
            )
        return ev

    def _is_strongly_correlated_pair(self, k1, k2):
        pair = tuple(sorted((k1, k2)))
        return len(self._matched_event_pairs.get(pair, {})) >= self.correlation_min_matches

    def _count_independent_sensors(self, sensor_keys):
        unique_keys = list(dict.fromkeys(sensor_keys))
        if not unique_keys:
            return 0, 0
        uncorrelated_singles = [
            k for k in unique_keys
            if not any(k != ok and self._is_strongly_correlated_pair(k, ok) for ok in unique_keys)
        ]
        correlated_members = [k for k in unique_keys if k not in uncorrelated_singles]
        visited = set()
        correlated_clusters = 0
        for start in correlated_members:
            if start in visited:
                continue
            correlated_clusters += 1
            stack = [start]
            while stack:
                cur = stack.pop()
                if cur in visited:
                    continue
                visited.add(cur)
                for nxt in correlated_members:
                    if nxt not in visited and self._is_strongly_correlated_pair(cur, nxt):
                        stack.append(nxt)
        independent_groups = len(uncorrelated_singles) + correlated_clusters
        return len(uncorrelated_singles), independent_groups

    def _quarantine_sensor_now(self, state, sensor_key, val, event_ts, event_mono, reason, preserve_raw=False):
        if not preserve_raw:
            state['last_raw_ts'] = event_ts
            state['last_raw_mono'] = event_mono
            state['last_raw_val'] = val
        state['quarantined_until_mono'] = event_mono + self.quarantine_sec
        state['cool_streak'] = 0
        state['trusted'] = False
        self._pending_anomalies.pop(sensor_key, None)
        print(f"[TPMS FILTER] Sensor {sensor_key} {reason}. Quarantined.", flush=True)

    def _accept_observation_into_state(self, state, current_val, now, mono_now, mark_trusted=False, allow_gradual_drift=False):
        state['hits'] += 1
        state['last_raw_ts'] = now
        state['last_raw_mono'] = mono_now
        state['last_raw_val'] = current_val

        history = state.setdefault('probation_history', [])
        history.append((mono_now, now, current_val))
        if len(history) > self.max_probation_history:
            del history[:-self.max_probation_history]

        if current_val < state['min_val']:
            state['min_val'] = current_val
            state['min_mono'] = mono_now
        elif (mono_now - state['min_mono']) > self.max_age:
            if self._agrees_with_ambient(current_val, mono_now, tolerance=2.0) or allow_gradual_drift:
                state['min_val'] = current_val
                state['min_mono'] = mono_now

        if mark_trusted:
            state['trusted'] = True
            state['last_accepted_val'] = current_val
            state['last_accepted_ts'] = now
            state['last_accepted_mono'] = mono_now
        elif state['trusted']:
            state['last_accepted_val'] = current_val
            state['last_accepted_ts'] = now
            state['last_accepted_mono'] = mono_now

    def _evaluate_pending_anomalies(self, now, mono_now):
        # Iterate over a snapshot of keys so deleting validated/expired entries cannot raise KeyError
        for key in list(self._pending_anomalies.keys()):
            pend = self._pending_anomalies.get(key)
            if pend is None:
                continue
            st = self.sensors.get(key)
            if st is None:
                self._pending_anomalies.pop(key, None)
                continue

            if (mono_now - pend['created_mono']) > self.pending_corroboration_sec:
                # Preserve sensor's most recent raw observation timestamp/value when pending expires
                self._quarantine_sensor_now(
                    st, key, pend['val'], pend['now'], pend['mono_now'],
                    f"uncorroborated jump (Δ{pend['signed_delta']:+.1f}°C) after {self.pending_corroboration_sec:.0f}s",
                    preserve_raw=True
                )
                continue

            # Gather corroborating previously trusted sensors (pending or recently moved in same direction)
            corroborators = [key]
            for other_key, o_pend in list(self._pending_anomalies.items()):
                if other_key == key:
                    continue
                o_st = self.sensors.get(other_key)
                if not o_st or not o_st['trusted'] or mono_now < o_st['quarantined_until_mono']:
                    continue
                same_dir = (o_pend['signed_delta'] > 0 and pend['signed_delta'] > 0) or (
                    o_pend['signed_delta'] < 0 and pend['signed_delta'] < 0
                )
                if same_dir and abs(abs(o_pend['signed_delta']) - abs(pend['signed_delta'])) <= max(0.6, self.correlation_delta_tol):
                    corroborators.append(other_key)

            for other_key, o_st in self.sensors.items():
                if other_key in corroborators or not o_st['trusted'] or mono_now < o_st['quarantined_until_mono']:
                    continue
                evs = self._recent_sensor_events.get(other_key, [])
                for _, ev_mono, _, _, ev_delta, ev_elig in reversed(evs):
                    if (mono_now - ev_mono) > self.common_mode_window_sec:
                        break
                    if ev_elig:
                        same_dir = (ev_delta > 0 and pend['signed_delta'] > 0) or (
                            ev_delta < 0 and pend['signed_delta'] < 0
                        )
                        if same_dir and abs(abs(ev_delta) - abs(pend['signed_delta'])) <= max(0.6, self.correlation_delta_tol):
                            corroborators.append(other_key)
                            break

            unique_corrob = list(dict.fromkeys(corroborators))
            if len(unique_corrob) >= self.common_mode_min_sensors:
                uncorrelated_singles, independent_groups = self._count_independent_sensors(unique_corrob)
                # Require at least two independent groups/corroborating units so a single correlated pair cannot hijack
                if independent_groups >= 2 and (uncorrelated_singles >= 1 or independent_groups >= 3):
                    for ck in unique_corrob:
                        cp = self._pending_anomalies.pop(ck, None)
                        cst = self.sensors.get(ck)
                        if cp and cst:
                            self._accept_observation_into_state(
                                cst, cp['val'], cp['now'], cp['mono_now'],
                                mark_trusted=True, allow_gradual_drift=True
                            )
                            self._record_event_and_correlate(
                                ck, cp['mono_now'], cp['now'], cp['val'], cp['signed_delta'], eligible=True
                            )
                    print(
                        f"[TPMS COMMON-MODE] Validated corroborated common-mode shift "
                        f"({pend['signed_delta']:+.1f}°C) across {len(unique_corrob)} trusted sensors "
                        f"({independent_groups} independent groups).",
                        flush=True
                    )

    def _has_corroborated_gradual_shift(self, sensor_key, signed_delta, mono_now):
        if abs(signed_delta) < 0.15:
            return False
        direction = 1 if signed_delta > 0 else -1
        agreeing = []
        for other_key, o_st in self.sensors.items():
            if not o_st['trusted'] or mono_now < o_st['quarantined_until_mono']:
                continue
            if other_key == sensor_key:
                agreeing.append(other_key)
                continue
            evs = self._recent_sensor_events.get(other_key, [])
            for _, ev_mono, _, _, ev_delta, ev_elig in reversed(evs):
                if (mono_now - ev_mono) > self.common_mode_window_sec:
                    break
                if ev_elig:
                    o_dir = 1 if ev_delta > 0 else (-1 if ev_delta < 0 else 0)
                    if o_dir == direction:
                        agreeing.append(other_key)
                        break

        unique_agreeing = list(dict.fromkeys(agreeing))
        if len(unique_agreeing) < self.common_mode_min_sensors:
            return False
        uncorrelated_singles, independent_groups = self._count_independent_sensors(unique_agreeing)
        return independent_groups >= 2 and (uncorrelated_singles >= 1 or independent_groups >= 3)

    def _probation_is_stable(self, state, mono_now):
        # Immediate eligibility once within climate bounds; no repeated-reading or dwell/span gate required
        latest_val = state.get('last_accepted_val', state.get('last_raw_val'))
        return latest_val is not None and self._is_within_climate_bounds(latest_val)

    def update_and_estimate_decision(self, current_val, now, tpms_id, model_name='Unknown'):
        now = float(now)
        mono_now = self._next_mono(now)
        self._purge_stale_state(mono_now)

        sensor_key = self.make_sensor_key(model_name, tpms_id)
        if sensor_key is None:
            print("[TPMS FILTER] Missing/invalid sensor ID; discarding packet.", flush=True)
            return EstimatorDecision('discard', reason='missing_sensor_id')

        # Validate physical climate bounds BEFORE mutating sensor or global state
        if not self._is_within_climate_bounds(current_val):
            print(
                f"[TPMS FILTER] Sensor {sensor_key} reading {current_val:.1f}°C outside bounds "
                f"[{self.min_valid_temp}, {self.max_valid_temp}]; discarding packet without modifying state.",
                flush=True
            )
            return EstimatorDecision('discard', reason='outside_climate_bounds')

        # Global monotonic packet timestamp protection after ID & physical validation
        if self.last_global_pkt_ts is not None and now < self.last_global_pkt_ts:
            print(
                f"[TPMS FILTER] Out-of-order global packet timestamp "
                f"(ts={now:.0f} < last_global_pkt_ts={self.last_global_pkt_ts:.0f}); discarding packet.",
                flush=True
            )
            return EstimatorDecision('discard', reason='out_of_order_global_ts')

        norm_model = str(model_name).strip() if model_name else 'Unknown'
        norm_id = str(tpms_id).strip()
        state = self.sensors.get(sensor_key)

        # Reset stale sensor history before processing a returning sensor
        if state is not None and (mono_now - state['last_raw_mono']) > self.max_age:
            print(
                f"[TPMS FILTER] Sensor {sensor_key} returned after {(mono_now - state['last_raw_mono']):.0f}s "
                f"(> max_age={self.max_age}s); resetting state.",
                flush=True
            )
            del self.sensors[sensor_key]
            self._recent_sensor_events.pop(sensor_key, None)
            self._pending_anomalies.pop(sensor_key, None)
            state = None

        self.last_global_pkt_ts = now

        if state is None:
            state = self._new_sensor_state(sensor_key, norm_model, norm_id, current_val, now, mono_now)
            self.sensors[sensor_key] = state
            self._record_event_and_correlate(sensor_key, mono_now, now, current_val, 0.0, eligible=False)
            self._evaluate_pending_anomalies(now, mono_now)
            print(
                f"[TPMS INTERCEPT] Model: {state['model']} | ID: {state['id']} | "
                f"Temp: {current_val}°C | Status: active",
                flush=True
            )
            return self._compute_consensus_decision(now, mono_now, allow_advance=True)

        # Per-sensor out-of-order timestamp guard
        if now < state['last_raw_ts']:
            print(
                f"[TPMS FILTER] Out-of-order packet from {sensor_key} "
                f"(ts={now:.0f} < last_raw_ts={state['last_raw_ts']:.0f}); discarding packet.",
                flush=True
            )
            return EstimatorDecision('discard', reason='out_of_order_sensor_ts')

        dt_mono_sec = max(0.0, mono_now - state['last_raw_mono'])
        dt_mono_min = dt_mono_sec / 60.0
        dt_event_min = max(0.0, now - state['last_raw_ts']) / 60.0

        # Debounce rapid identical burst frames without refreshing observation timestamps
        min_burst_interval = 60.0
        if current_val == state['last_raw_val'] and dt_mono_sec < min_burst_interval:
            print(f"[TPMS FILTER] Debouncing rapid burst duplicate frame from sensor {sensor_key}.", flush=True)
            self._evaluate_pending_anomalies(now, mono_now)
            print(
                f"[TPMS INTERCEPT] Model: {state['model']} | ID: {state['id']} | "
                f"Temp: {current_val}°C | Status: active",
                flush=True
            )
            return self._compute_consensus_decision(now, mono_now, allow_advance=True)

        prev_raw_val = state['last_raw_val']
        raw_delta = abs(current_val - prev_raw_val)
        signed_delta = current_val - prev_raw_val
        raw_rate_per_min = (raw_delta / dt_mono_min) if dt_mono_min > 0.0 else (raw_delta * 60.0)
        max_allowed_step = self.max_step_rate_per_min * dt_mono_min

        # If currently quarantined, check cooling progress
        if mono_now < state['quarantined_until_mono']:
            state['last_raw_ts'] = now
            state['last_raw_mono'] = mono_now
            state['last_raw_val'] = current_val
            self._record_event_and_correlate(sensor_key, mono_now, now, current_val, signed_delta, eligible=False)

            cooling_step = prev_raw_val - current_val
            if cooling_step > 0.0 and raw_rate_per_min <= self.max_step_rate_per_min:
                state['cool_streak'] += 1
            else:
                state['cool_streak'] = 0

            if state['cool_streak'] >= 2:
                state['quarantined_until_mono'] = 0.0
                state['cool_streak'] = 0
                state['trusted'] = True
                state['last_accepted_val'] = current_val
                state['last_accepted_ts'] = now
                state['last_accepted_mono'] = mono_now
                print(
                    f"[TPMS FILTER] Sensor {sensor_key} exited quarantine early at {current_val:.1f}°C.",
                    flush=True
                )
            self._evaluate_pending_anomalies(now, mono_now)
            return self._compute_consensus_decision(now, mono_now, allow_advance=True)

        # Quarantine timeout expired: restore sensor directly as active/trusted
        if state['quarantined_until_mono'] > 0.0 and mono_now >= state['quarantined_until_mono']:
            state['quarantined_until_mono'] = 0.0
            state['cool_streak'] = 0
            state['trusted'] = True
            state['first_seen'] = now
            state['first_seen_mono'] = mono_now
            state['probation_history'] = [(mono_now, now, current_val)]
            state['last_raw_ts'] = now
            state['last_raw_mono'] = mono_now
            state['last_raw_val'] = current_val
            state['last_accepted_val'] = current_val
            state['last_accepted_ts'] = now
            state['last_accepted_mono'] = mono_now
            self._record_event_and_correlate(sensor_key, mono_now, now, current_val, 0.0, eligible=True)
            self._evaluate_pending_anomalies(now, mono_now)
            print(
                f"[TPMS FILTER] Sensor {sensor_key} quarantine expired; restored at {current_val:.1f}°C.",
                flush=True
            )
            return self._compute_consensus_decision(now, mono_now, allow_advance=True)

        # Check monotonic rate/step anomaly (upward jumps only) or cumulative rise above floor
        cumulative_rise = current_val - state['min_val']
        is_rapid_jump = (signed_delta > 0.0) and (
            (raw_delta > max_allowed_step and raw_delta >= 0.5) or (
                dt_mono_sec > 60.0 and raw_rate_per_min > self.max_rate and raw_delta >= 3.0
            )
        )
        is_cumulative_spike = (cumulative_rise >= 3.0) and not self._agrees_with_ambient(
            current_val, mono_now, tolerance=2.0
        )

        # Rapid jumps on trusted sensors always enter pending corroboration first (even if also >= 3°C above floor);
        # slow cumulative-only spikes without a rapid jump retain immediate quarantine.
        if is_rapid_jump and state['trusted']:
            state['last_raw_ts'] = now
            state['last_raw_mono'] = mono_now
            state['last_raw_val'] = current_val
            self._pending_anomalies[sensor_key] = {
                'val': current_val,
                'now': now,
                'mono_now': mono_now,
                'created_mono': mono_now,
                'signed_delta': signed_delta,
            }
            print(
                f"[TPMS PENDING] Sensor {sensor_key} rapid jump (Δ{signed_delta:+.1f}°C in {dt_mono_min:.2f}m) "
                f"held for {self.pending_corroboration_sec:.0f}s common-mode check.",
                flush=True
            )
            self._evaluate_pending_anomalies(now, mono_now)
            return self._compute_consensus_decision(now, mono_now, allow_advance=True)

        if is_rapid_jump or is_cumulative_spike:
            reason = (
                f"rate/step anomaly (Δ{raw_delta:.1f}°C in {dt_mono_min:.2f}m mono, {dt_event_min:.2f}m event)"
                if is_rapid_jump
                else f"cumulative rise (+{cumulative_rise:.1f}°C above floor)"
            )
            self._quarantine_sensor_now(state, sensor_key, current_val, now, mono_now, reason)
            self._record_event_and_correlate(sensor_key, mono_now, now, current_val, signed_delta, eligible=False)
            self._evaluate_pending_anomalies(now, mono_now)
            return self._compute_consensus_decision(now, mono_now, allow_advance=True)

        # Valid bounded, non-anomalous observation: accept directly into sensor state
        was_trusted = state['trusted']
        gradual_corrob = was_trusted and self._has_corroborated_gradual_shift(sensor_key, signed_delta, mono_now)
        self._accept_observation_into_state(
            state, current_val, now, mono_now, mark_trusted=True, allow_gradual_drift=gradual_corrob
        )
        self._record_event_and_correlate(
            sensor_key, mono_now, now, current_val, signed_delta, eligible=True
        )

        # Force-flushed print: renders live in the foreground terminal window only.
        # Bypasses the WeeWX logging system entirely, leaving zero persistent traces on disk.
        print(
            f"[TPMS INTERCEPT] Model: {state['model']} | ID: {state['id']} | "
            f"Temp: {current_val}°C | Status: active",
            flush=True
        )

        self._evaluate_pending_anomalies(now, mono_now)
        return self._compute_consensus_decision(now, mono_now, allow_advance=True)

    def _compute_consensus_decision(self, now, mono_now, allow_advance=True):
        # Purge stale sensors using monotonic absence time
        candidates = []  # list of (acc_val, acc_ts, acc_mono, sensor_key)
        for sensor_key, state in list(self.sensors.items()):
            if (mono_now - state['last_raw_mono']) > self.max_age:
                del self.sensors[sensor_key]
                self._recent_sensor_events.pop(sensor_key, None)
                self._pending_anomalies.pop(sensor_key, None)
                continue

            if not state['trusted']:
                continue

            if mono_now < state['quarantined_until_mono']:
                continue

            acc_val = state['last_accepted_val']
            acc_ts = state['last_accepted_ts']
            acc_mono = state['last_accepted_mono']
            if acc_val is None or acc_ts is None or acc_mono is None:
                continue

            # Candidate freshness check for consensus participation
            if (mono_now - acc_mono) > self.consensus_max_age_sec:
                continue

            if not self._is_within_climate_bounds(acc_val):
                continue

            candidates.append((acc_val, acc_ts, acc_mono, sensor_key))

        if not candidates:
            return self._hold_or_discard(now, mono_now)

        # Require contributing observations to be reasonably synchronized in time
        newest_mono = max(c[2] for c in candidates)
        sync_candidates = [
            c for c in candidates if (newest_mono - c[2]) <= self.max_consensus_spread_sec
        ]
        if not sync_candidates:
            return self._hold_or_discard(now, mono_now)

        active_ref = self._active_ambient_ref(mono_now)

        # Require at least min_initial_sensors (2) distinct synchronized sensors before initial consensus
        if active_ref is None and len(sync_candidates) < self.min_initial_sensors:
            print(
                f"[TPMS FILTER] Waiting for initial consensus ({len(sync_candidates)}/{self.min_initial_sensors} "
                f"synchronized sensors); holding until corroborated.",
                flush=True
            )
            return self._hold_or_discard(now, mono_now)

        vals = sorted(c[0] for c in sync_candidates)

        # Strict two-sensor divergence safeguard (including exact boundary)
        if len(vals) == 2 and (vals[1] - vals[0]) >= self.max_two_sensor_diff:
            if active_ref is not None:
                d0 = abs(vals[0] - active_ref)
                d1 = abs(vals[1] - active_ref)
                # Only pick a candidate when one clearly anchors to active_ref and the other diverges
                if min(d0, d1) <= 1.0 and max(d0, d1) >= self.max_two_sensor_diff:
                    chosen = vals[0] if d0 < d1 else vals[1]
                    print(
                        f"[TPMS FILTER] Two-sensor split ({vals[0]:.1f}°C vs {vals[1]:.1f}°C); "
                        f"anchored candidate {chosen:.1f}°C agrees with ambient ref {active_ref:.1f}°C.",
                        flush=True
                    )
                    vals = [chosen]
                else:
                    print(
                        f"[TPMS FILTER] Two-sensor split ({vals[0]:.1f}°C vs {vals[1]:.1f}°C, "
                        f"gap={vals[1] - vals[0]:.1f}°C) lacks clear anchor to ambient ref {active_ref:.1f}°C; rejecting.",
                        flush=True
                    )
                    return self._hold_or_discard(now, mono_now)
            else:
                print(
                    f"[TPMS FILTER] Two-sensor split ({vals[0]:.1f}°C vs {vals[1]:.1f}°C) "
                    f"exceeds threshold without established ambient; rejecting.",
                    flush=True
                )
                return self._hold_or_discard(now, mono_now)

        med = statistics.median(vals)
        cluster = [v for v in vals if abs(v - med) <= self.cluster_window]

        if not cluster:
            return self._hold_or_discard(now, mono_now)

        n = len(cluster)
        if n == 1:
            ambient = cluster[0]
        elif n == 2:
            ambient = sum(cluster) / 2.0
        else:
            ambient = statistics.median(cluster)

        latest_obs_ts = max(c[1] for c in sync_candidates)
        latest_obs_mono = max(c[2] for c in sync_candidates)
        had_new_observation = (self.last_obs_mono is None) or (latest_obs_mono > self.last_obs_mono)

        if allow_advance:
            self.last_ambient_val = ambient
            self.last_ambient_ts = now
            # Only advance observation freshness & reference TTL when new accepted observations arrive
            if had_new_observation:
                self.last_obs_ts = latest_obs_ts
                self.last_obs_mono = latest_obs_mono
                self.last_ref_val = ambient
                self.last_ref_obs_mono = latest_obs_mono

        corr_note = f" | corr_groups={len(self._correlated_groups)}" if self._correlated_groups else ""
        print(
            f"[TPMS FILTER] Computed median-centered ambient baseline -> {ambient:.1f}°C{corr_note}",
            flush=True
        )
        return EstimatorDecision('estimate', ambient=ambient, is_hold=False, reason='consensus')

    def _hold_or_discard(self, now, mono_now):
        # Hold is anchored to last genuine accepted observation freshness, never refreshed by unaccepted packets
        if self.last_ambient_val is not None and self.last_obs_mono is not None:
            obs_age_mono = mono_now - self.last_obs_mono
            if obs_age_mono <= self.hold_sec:
                est_age = int(now - self.last_ambient_ts) if self.last_ambient_ts is not None else -1
                print(
                    f"[TPMS FILTER] No active consensus candidates; holding last ambient "
                    f"{self.last_ambient_val:.1f}°C (obs_age={int(obs_age_mono)}s, est_age={est_age}s).",
                    flush=True
                )
                return EstimatorDecision('estimate', ambient=self.last_ambient_val, is_hold=True, reason='bounded_hold')
        return EstimatorDecision('discard', reason='no_consensus_and_hold_expired')

    def update_and_estimate(self, current_val, now, tpms_id, model_name='Unknown'):
        decision = self.update_and_estimate_decision(current_val, now, tpms_id, model_name=model_name)
        if decision.action == 'discard':
            return None
        return decision.ambient


class SDRDriver(weewx.drivers.AbstractDevice):

    TIMESTAMP_MATCH_THRESHHOLD = 1

    def __init__(self, **stn_dict):
        loginf('driver version is %s' % DRIVER_VERSION)
        self._model = stn_dict.get('model', 'SDR')
        loginf('model is %s' % self._model)
        self._log_lines = tobool(stn_dict.get('log_lines', False))
        self._log_unknown = tobool(stn_dict.get('log_unknown_sensors', False))
        self._log_unmapped = tobool(stn_dict.get('log_unmapped_sensors', False))
        self._sensor_map = stn_dict.get('sensor_map', {})
        loginf('sensor map is %s' % self._sensor_map)
        self._ts_delta = stn_dict.get('timestamp_match_threshhold', SDRDriver.TIMESTAMP_MATCH_THRESHHOLD)
        cmd = stn_dict.get('cmd', DEFAULT_CMD)
        path = stn_dict.get('path', None)
        ld_library_path = stn_dict.get('ld_library_path', None)
        self._last_pkt = None # avoid duplicate sequential packets
        self._mgr = ProcManager()
        self._mgr.startup(cmd, path, ld_library_path)

        # --- TPMS ESTIMATOR INIT ---
        self.max_age = int(stn_dict.get('max_age', 3600))             # Purge after 1 hour
        self.quarantine_sec = int(stn_dict.get('quarantine', 7200))   # 2-hour timeout for hot tires
        self.max_rate = float(stn_dict.get('max_rate', 0.11))         # 0.11°C is approx 0.2°F per min
        self.dwell_sec = int(stn_dict.get('dwell_sec', 0))            # No multi-minute dwell delay required
        self.hold_sec = int(stn_dict.get('hold_sec', 1800))           # 30-min bounded hold during brief consensus gaps

        # Sane Celsius bounds for the local climate of San Diego, California
        self.min_valid_temp = float(stn_dict.get('min_temp', 0.0))
        self.max_valid_temp = float(stn_dict.get('max_temp', 46.0))

        self.estimator = TPMSAmbientEstimator(
            max_age=self.max_age,
            quarantine_sec=self.quarantine_sec,
            max_rate=self.max_rate,
            dwell_sec=self.dwell_sec,
            hold_sec=self.hold_sec,
            min_valid_temp=self.min_valid_temp,
            max_valid_temp=self.max_valid_temp,
            probation_hits=int(stn_dict.get('probation_hits', 1)),
            probation_span_sec=int(stn_dict.get('probation_span_sec', 0)),
            max_probation_spread=float(stn_dict.get('max_probation_spread', 99.0)),
            max_probation_trend=float(stn_dict.get('max_probation_trend', 99.0)),
            min_initial_sensors=int(stn_dict.get('min_initial_sensors', 2)),
            max_step_rate_per_min=float(stn_dict.get('max_step_rate_per_min', 0.5)),
            cluster_window=float(stn_dict.get('cluster_window', 2.5)),
            ambient_ref_ttl_sec=int(stn_dict.get('ambient_ref_ttl_sec', 1800)),
            max_ambient_divergence=float(stn_dict.get('max_ambient_divergence', 3.5)),
            max_two_sensor_diff=float(stn_dict.get('max_two_sensor_diff', 3.5)),
            probation_ambient_tolerance=float(stn_dict.get('probation_ambient_tolerance', 2.0)),
            consensus_max_age_sec=int(stn_dict.get('consensus_max_age_sec', 1800)),
            max_consensus_spread_sec=int(stn_dict.get('max_consensus_spread_sec', 900)),
            pending_corroboration_sec=float(stn_dict.get('pending_corroboration_sec', 180.0)),
        )
        # Backwards-compatible attribute aliases
        self.sensors = self.estimator.sensors

    def closePort(self):
        self._mgr.shutdown()

    @property
    def hardware_name(self):
        return self._model

    def genLoopPackets(self):
        while self._mgr.running():
            for lines in self._mgr.get_stdout():
                if self._log_lines:
                    loginf("lines: %s" % lines)

                for packet in PacketFactory.create(lines):
                    if not packet:
                        if self._log_unknown:
                            loginf("unparsed: %s" % lines)
                        continue

                    pkt = self.map_to_fields(packet, self._sensor_map)

                    if not pkt:
                        if self._log_unmapped:
                            loginf("unmapped: %s" % packet)
                        continue

                    # ---------------------------------------------------------
                    # TPMS ESTIMATOR CHOKE POINT
                    # ---------------------------------------------------------
                    raw_tpms_id = packet.get('tpms_id.sane.UniversalTPMSPacket')
                    raw_tpms_model = packet.get('tpms_model.sane.UniversalTPMSPacket', 'Unknown')

                    if raw_tpms_id is not None and 'outTemp' in pkt:
                        now = pkt.get('dateTime', time.time())
                        wall_now = time.time()
                        if not now or now > wall_now + 300 or now < wall_now - 86400:
                            now = wall_now
                            pkt['dateTime'] = now

                        decision = self.estimator.update_and_estimate_decision(
                            pkt['outTemp'],
                            now,
                            raw_tpms_id,
                            model_name=raw_tpms_model
                        )

                        if decision.action != 'estimate' or decision.ambient is None:
                            # Rejected/invalid packet or no legitimate ambient observation yet.
                            # Drop before duplicate checking or yielding.
                            continue

                        pkt['outTemp'] = decision.ambient

                    # ---------------------------------------------------------
                    # DUPLICATE SUPPRESSION
                    # ---------------------------------------------------------
                    if self._packets_match(pkt, self._last_pkt):
                        continue

                    self._last_pkt = pkt

                    yield pkt

            # report any errors
            for line in self._mgr.get_stderr():
                line = line.strip()
                if line:
                    print(f"[SDR HEALTH ERROR] {line}", flush=True)
        else:
            for line in self._mgr.get_stderr():
                line = line.strip()
                if line:
                    print(f"[SDR HEALTH CRITICAL] {line}", flush=True)
            print("[SDR HEALTH CRITICAL] rtl_433 process exited. Waiting 60 seconds for WeeWX auto-retry...", flush=True)
            raise weewx.WeeWxIOError("rtl_433 process is not running")

    def _packets_match(self, pkt1, pkt2):
        # see if two packets match.  this is more than just a direct comparison
        # of packets.  if the data match, but the timestamps are different,
        # then that is considered different, but only if the timestamp is
        # bigger than the sampling period for the hardware.
        if pkt1 != pkt2:
            return False
        a = copy.deepcopy(pkt1)
        b = copy.deepcopy(pkt2)
        a_ts = a.pop('dateTime')
        b_ts = b.pop('dateTime')
        if a != b:
            return False
        if abs(a_ts - b_ts) > self._ts_delta:
            return False
        return True

    @staticmethod
    def map_to_fields(pkt, sensor_map):
        # selectively get elements from the packet using the specified sensor
        # map.  if the identifier is found, then use its value.  if not, then
        # skip it completely (it is not given a None value).  include the
        # time stamp and unit system only if we actually got data.
        packet = dict()
        for n in sensor_map.keys():
            label = SDRDriver._find_match(sensor_map[n], pkt.keys())
            if label:
                packet[n] = pkt.get(label)
        if packet:
            for k in ['dateTime', 'usUnits']:
                packet[k] = pkt[k]
        return packet

    @staticmethod
    def _find_match(pattern, keylist):
        # find the first key in pkt that matches the specified pattern.
        # the general form of a pattern is:
        #   <observation_name>.<sensor_id>.<packet_type>
        # do glob-style matching.
        if pattern in keylist:
            return pattern
        match = None
        pparts = pattern.split('.')
        if len(pparts) == 3:
            for k in keylist:
                kparts = k.split('.')
                if (len(kparts) == 3 and
                    SDRDriver._part_match(pparts[0], kparts[0]) and
                    SDRDriver._part_match(pparts[1], kparts[1]) and
                    SDRDriver._part_match(pparts[2], kparts[2])):
                    match = k
                    break
                elif pparts[0] == k:
                    match = k
                    break
        return match

    @staticmethod
    def _part_match(pattern, value):
        # use glob matching for parts of the tuple
        matches = fnmatch.filter([value], pattern)
        return True if matches else False


def main():
    import optparse
    import syslog

    usage = """%prog [--debug] [--help] [--version]
        [--action=(show-packets | show-detected | list-supported)]
        [--cmd=RTL_CMD] [--path=PATH] [--ld_library_path=LD_LIBRARY_PATH]"""

    syslog.openlog('sdr', syslog.LOG_PID | syslog.LOG_CONS)
    syslog.setlogmask(syslog.LOG_UPTO(syslog.LOG_INFO))
    parser = optparse.OptionParser(usage=usage)
    parser.add_option('--version', dest='version', action='store_true',
                      help='display driver version')
    parser.add_option('--debug', dest='debug', action='store_true',
                      help='display diagnostic information while running')
    parser.add_option('--cmd', dest='cmd', default=DEFAULT_CMD,
                      help='rtl command with options')
    parser.add_option('--path', dest='path',
                      help='value for PATH')
    parser.add_option('--ld_library_path', dest='ld_library_path',
                      help='value for LD_LIBRARY_PATH')
    parser.add_option('--config',
                      help='configuration file with sensor map')
    parser.add_option('--hide', dest='hidden', default='empty',
                      help='output to be hidden')
    parser.add_option('--action', dest='action', default='show-packets',
                      help='actions include show-packets, show-detected, list-supported')

    (options, args) = parser.parse_args()

    if options.version:
        print("sdr driver version %s" % DRIVER_VERSION)
        exit(1)

    if options.debug:
        syslog.setlogmask(syslog.LOG_UPTO(syslog.LOG_DEBUG))

    sensor_map = dict()
    if options.config:
        import weecfg
        config_path, config_dict = weecfg.read_config(options.config)
        sensor_map = config_dict.get('SDR', {}).get('sensor_map', {})

    if options.action == 'list-supported':
        pkt_names = PacketFactory.known_packets()
        print("%s known packet types" % len(pkt_names))
        for pt in pkt_names:
            print("%s '%s'" % (pt.__name__, pt.IDENTIFIER))
    elif options.action == 'show-detected':
        # display identifiers for detected sensors
        mgr = ProcManager()
        mgr.startup(options.cmd, path=options.path,
                    ld_library_path=options.ld_library_path)
        detected = dict()
        for lines in mgr.get_stdout():
            # print("out: %s" % lines)
            for p in PacketFactory.create(lines):
                if p:
                    del p['usUnits']
                    del p['dateTime']
                    keys = p.keys()
                    label = re.sub(r'^[^\.]+', '', keys[0])
                    if label not in detected:
                        detected[label] = 0
                    detected[label] += 1
                print(detected)
    else:
        hidden = [x.strip() for x in options.hidden.split(',')]
        mgr = ProcManager()
        mgr.startup(options.cmd, path=options.path,
                    ld_library_path=options.ld_library_path)
        for lines in mgr.get_stdout():
            if 'out' not in hidden and (
                    'empty' not in hidden or len(lines)):
                print("out: %s" % lines)
            for p in PacketFactory.create(lines):
                if p:
                    if 'parsed' not in hidden:
                        print('parsed: %s' % p)
                    if sensor_map:
                        m = SDRDriver.map_to_fields(p, sensor_map)
                        if m:
                            if 'mapped' not in hidden:
                                print('mapped: %s' % m)
        for line in mgr.get_stderr():
            line = line.rstrip()
            print("err: %s" % line)


if __name__ == '__main__':
    main()