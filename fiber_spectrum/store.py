"""Transaction boundary and the append-only input journal."""
import json
import sqlite3
from fractions import Fraction

SCHEMA = '''
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, key TEXT UNIQUE NOT NULL,
    minute INTEGER NOT NULL, action TEXT NOT NULL, payload TEXT NOT NULL, receipt TEXT,
    retry_of TEXT REFERENCES events(key));
CREATE TABLE IF NOT EXISTS physical(action TEXT, key TEXT, seq INTEGER REFERENCES events,
    PRIMARY KEY(action,key));
CREATE TABLE IF NOT EXISTS aliases(key TEXT PRIMARY KEY, seq INTEGER REFERENCES events);
CREATE TABLE IF NOT EXISTS cores(id TEXT PRIMARY KEY, length INTEGER CHECK(length>0),
    initial INTEGER, start INTEGER REFERENCES events, broken INTEGER REFERENCES events, point INTEGER);
CREATE TABLE IF NOT EXISTS ends(id TEXT PRIMARY KEY, core TEXT REFERENCES cores, site TEXT,
    tail INTEGER CHECK(tail>=0), initial INTEGER);
CREATE TABLE IF NOT EXISTS joints(id TEXT PRIMARY KEY, a TEXT REFERENCES ends, b TEXT REFERENCES ends,
    start INTEGER REFERENCES events, stop INTEGER REFERENCES events);
CREATE TABLE IF NOT EXISTS joined_ends(endpoint TEXT PRIMARY KEY REFERENCES ends, joint TEXT REFERENCES joints);
CREATE TABLE IF NOT EXISTS trims(seq INTEGER REFERENCES events, endpoint TEXT REFERENCES ends,
    tail_before INTEGER, tail_after INTEGER, length_before INTEGER, length_after INTEGER,
    PRIMARY KEY(seq,endpoint));
CREATE TABLE IF NOT EXISTS topology_events(seq INTEGER PRIMARY KEY REFERENCES events, edge TEXT, action TEXT);
CREATE TABLE IF NOT EXISTS candidates(id TEXT PRIMARY KEY, seq INTEGER REFERENCES events, data TEXT, decision TEXT);
CREATE TABLE IF NOT EXISTS splice_plans(id TEXT, seq INTEGER REFERENCES events, data TEXT, PRIMARY KEY(id,seq));
CREATE TABLE IF NOT EXISTS paths(id TEXT PRIMARY KEY, source TEXT REFERENCES ends, target TEXT REFERENCES ends);
CREATE TABLE IF NOT EXISTS revisions(id INTEGER PRIMARY KEY, path TEXT REFERENCES paths,
    start INTEGER REFERENCES events, stop INTEGER REFERENCES events, data TEXT, UNIQUE(path,start));
CREATE UNIQUE INDEX IF NOT EXISTS one_revision ON revisions(path) WHERE stop IS NULL;
CREATE TABLE IF NOT EXISTS captures(id TEXT PRIMARY KEY, seq INTEGER REFERENCES events,
    revision INTEGER REFERENCES revisions, data TEXT);
CREATE TABLE IF NOT EXISTS rounds(id TEXT PRIMARY KEY, seq INTEGER REFERENCES events,
    revision INTEGER REFERENCES revisions, forward TEXT REFERENCES captures, reverse TEXT REFERENCES captures,
    previous TEXT REFERENCES rounds, data TEXT, start INTEGER REFERENCES events, stop INTEGER REFERENCES events);
CREATE UNIQUE INDEX IF NOT EXISTS one_round ON rounds(revision) WHERE start IS NOT NULL AND stop IS NULL;
CREATE TABLE IF NOT EXISTS rule_versions(id TEXT PRIMARY KEY, seq INTEGER REFERENCES events, data TEXT);
CREATE TABLE IF NOT EXISTS port_versions(port TEXT, version TEXT REFERENCES rule_versions,
    start INTEGER REFERENCES events, stop INTEGER REFERENCES events, PRIMARY KEY(port,start));
CREATE UNIQUE INDEX IF NOT EXISTS one_port_version ON port_versions(port) WHERE stop IS NULL;
CREATE TABLE IF NOT EXISTS services(id TEXT PRIMARY KEY, state TEXT);
CREATE TABLE IF NOT EXISTS plans(id INTEGER PRIMARY KEY REFERENCES events, service TEXT REFERENCES services,
    revision INTEGER REFERENCES revisions, version TEXT REFERENCES rule_versions, data TEXT);
CREATE TABLE IF NOT EXISTS openings(id INTEGER PRIMARY KEY REFERENCES events, service TEXT REFERENCES services,
    revision INTEGER REFERENCES revisions, round TEXT REFERENCES rounds, plan INTEGER REFERENCES plans,
    start INTEGER REFERENCES events, stop INTEGER REFERENCES events, data TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS one_opening ON openings(service) WHERE stop IS NULL;
CREATE TABLE IF NOT EXISTS dependencies(opening INTEGER REFERENCES openings, kind TEXT, edge TEXT,
    PRIMARY KEY(opening,kind,edge));
CREATE INDEX IF NOT EXISTS edge_dependencies ON dependencies(kind,edge);
CREATE TABLE IF NOT EXISTS slots(opening INTEGER REFERENCES openings, port TEXT, slot INTEGER CHECK(slot BETWEEN 0 AND 15),
    start INTEGER REFERENCES events, stop INTEGER REFERENCES events, PRIMARY KEY(opening,port));
CREATE UNIQUE INDEX IF NOT EXISTS one_slot ON slots(port,slot) WHERE stop IS NULL;
CREATE TABLE IF NOT EXISTS outages(service TEXT REFERENCES services, opening INTEGER REFERENCES openings,
    start INTEGER REFERENCES events, stop INTEGER REFERENCES events, cause TEXT, PRIMARY KEY(service,start));
CREATE TABLE IF NOT EXISTS service_history(service TEXT REFERENCES services, seq INTEGER REFERENCES events,
    state TEXT, PRIMARY KEY(service,seq));
'''


class Reject(Exception):
    def __init__(self, reason, **details):
        self.reason = reason
        self.details = details


def fraction(value):
    return Fraction(value['numerator'], value['denominator'])


def rational(value):
    value = Fraction(value)
    return dict(numerator=value.numerator, denominator=value.denominator)


def normalize(value):
    if isinstance(value, float):
        raise Reject('FLOAT_INPUT')
    if isinstance(value, dict):
        if value.keys() == {'numerator', 'denominator'}:
            denominator = integer(value['denominator'])
            if denominator == 0:
                raise Reject('ZERO_DENOMINATOR')
            return rational(Fraction(integer(value['numerator']), denominator))
        return {k: normalize(v) for k, v in value.items()}
    if isinstance(value, list):
        return [normalize(v) for v in value]
    return value


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def integer(value, low=None, high=None):
    if type(value) is not int or (low is not None and value < low) or (high is not None and value > high):
        raise Reject('INVALID_INTEGER', value=value)
    return value


def name(value):
    if not isinstance(value, str) or not value.strip():
        raise Reject('INVALID_NAME')
    return value


def sequence(value):
    if not isinstance(value, list):
        raise Reject('INVALID_LIST')
    return value


OBJECT_KEYS = ('service', 'round', 'capture', 'path', 'candidate', 'joint', 'core', 'work', 'version')
PHYSICAL = {'splice.join', 'splice.cut', 'splice.break', 'trace.capture', 'spectrum.open', 'spectrum.restore'}


class Store:
    def __init__(self, path, *, initialize=False):
        if str(path) == ':memory:' or initialize:
            self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        else:
            from pathlib import Path
            self.db = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=rw', uri=True,
                                      timeout=10, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA foreign_keys=ON')
        if initialize or str(path) == ':memory:':
            self.db.executescript('BEGIN IMMEDIATE;'+SCHEMA+'COMMIT;')

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.db.close()

    def run(self, sql, *args):
        return self.db.execute(sql, args)

    def all(self, sql, *args):
        return self.run(sql, *args).fetchall()

    def one(self, sql, *args):
        return self.run(sql, *args).fetchone()

    def require(self, sql, *args, reason='NOT_FOUND'):
        row = self.one(sql, *args)
        if row is None:
            raise Reject(reason, reference=list(args))
        return row

    # Heavy handlers whose calculations must not hold the SQLite write lock.
    # The prepare call performs only read-only work (pairing math or the
    # along-route power waterfall plus slot checks); the apply call re-reads
    # every fact authoritatively inside the write transaction, so a result
    # computed before another submission committed can never decide the
    # receipt.  All other handlers stay fully transactional as before.
    def _preparers(self, group, verb):
        from . import lifecycle, matching
        if group == 'trace' and verb in ('assess', 'retest'):
            retest = verb == 'retest'
            return (lambda s, p: matching.prepare_assess(s, p, retest),
                    lambda s, seq, p: matching.apply_assess(s, seq, p, retest))
        if group == 'spectrum' and verb in ('open', 'restore'):
            restore = verb == 'restore'
            return (lambda s, p: lifecycle.prepare_activation(s, p, restore),
                    lambda s, seq, p: lifecycle.apply_activation(s, seq, p, restore))
        return None

    def submit(self, action, payload):
        from . import lifecycle, matching, slots, topology
        key = payload.get('event_id') if isinstance(payload, dict) else None
        obj = next((payload[k] for k in OBJECT_KEYS if k in payload), None) if isinstance(payload, dict) else None
        obj = obj if isinstance(obj, str) else None

        def response(result, reason, **extra):
            return {'object': obj, 'input_key': key if isinstance(key, str) else None, 'result': result, 'reason': reason,
                    'revision': payload['revision'] if isinstance(payload, dict) and type(payload.get('revision')) is int else None,
                    'evidence': [], **extra}

        try:
            name(key)
            payload = normalize(payload)
            minute = integer(payload['minute'], 0, 2**63 - 1)
            raw = encode({k: v for k, v in payload.items() if k != 'event_id'})
            physical = name(payload['physical_key']) if action in PHYSICAL else None
            group, verb = action.split('.')
            preparer = self._preparers(group, verb)

            # Lock-free idempotency read: a finished retransmission is answered
            # immediately without blocking or repeating any calculation.
            existing = self.one('SELECT * FROM events WHERE key=? UNION ALL SELECT e.* FROM aliases a JOIN events e ON e.seq=a.seq WHERE a.key=?', key, key)
            if existing:
                if existing['action'] != action or existing['payload'] != raw:
                    return response('rejected', 'EVENT_KEY_CONFLICT')
                return json.loads(existing['receipt'])

            # Lock-free preparation.  Business rejects computed here are still
            # journaled in the write transaction below, so their receipts remain
            # idempotent and queryable exactly like every other rejection.  A
            # prepared success is deliberately not reused: the apply phase re-reads
            # every fact and re-decides, so its result cannot go stale.
            prepare_error = None
            if preparer is not None:
                try:
                    preparer[0](self, payload)
                except Reject as exc:
                    prepare_error = exc
                except (KeyError, TypeError, ValueError, OverflowError, AttributeError, IndexError) as exc:
                    prepare_error = Reject('INVALID_INPUT', detail=str(exc))

            self.run('BEGIN IMMEDIATE')
            try:
                old = self.one('SELECT * FROM events WHERE key=? UNION ALL SELECT e.* FROM aliases a JOIN events e ON e.seq=a.seq WHERE a.key=?', key, key)
                if old:
                    if old['action'] != action or old['payload'] != raw:
                        raise Reject('EVENT_KEY_CONFLICT')
                    self.run('COMMIT')
                    return json.loads(old['receipt'])
                if physical:
                    old = self.one('SELECT e.* FROM physical p JOIN events e USING(seq) WHERE p.action=? AND p.key=?', action, physical)
                if old and old['payload'] == raw:
                    self.run('INSERT INTO aliases VALUES(?,?)', key, old['seq'])
                    self.run('COMMIT')
                    return json.loads(old['receipt'])
                retry = payload.get('retry_of')
                prior = self.one('SELECT * FROM events WHERE key=? UNION ALL SELECT e.* FROM aliases a JOIN events e USING(seq) WHERE a.key=?', retry, retry) if isinstance(retry, str) else None
                last = self.one('SELECT MAX(minute) AS minute FROM events WHERE json_extract(receipt,\'$.reason\') IS NOT \'LATE_EVENT\'')['minute']
                seq = self.run('INSERT INTO events(key,minute,action,payload,retry_of) VALUES(?,?,?,?,?)',
                               key, minute, action, raw, prior['key'] if prior else None).lastrowid
                if physical and not old:
                    self.run('INSERT INTO physical VALUES(?,?,?)', action, physical, seq)
                self.run('SAVEPOINT business')
                try:
                    if last is not None and minute < last:
                        raise Reject('LATE_EVENT', latest_minute=last)
                    if old:
                        raise Reject('PHYSICAL_KEY_CONFLICT', evidence=[old['key']])
                    if retry is not None:
                        name(retry)
                        identity = payload.get('service', payload.get('work', obj))
                        original = json.loads(prior['payload']) if prior else {}
                        original_identity = original.get('service', original.get('work', next((original[k] for k in OBJECT_KEYS if k in original), None)))
                        if (not prior or json.loads(prior['receipt'])['result'] != 'rejected'
                                or prior['action'].split('.')[0] != action.split('.')[0] or identity != original_identity):
                            raise Reject('INVALID_RETRY')
                    if preparer is not None:
                        # Reject the prepared outcome first so it stays the answer
                        # when no intervening commit could have changed it; a state
                        # change means the authoritative apply re-decides below.
                        if prepare_error is not None:
                            raise prepare_error
                        result = preparer[1](self, seq, payload)
                    else:
                        handlers = {'splice': topology.HANDLERS, 'trace': matching.HANDLERS,
                                    'spectrum': {**slots.HANDLERS, **lifecycle.HANDLERS}}
                        result = handlers[group][verb](self, seq, payload)
                    receipt = response(result.pop('result', 'accepted'), result.pop('reason', 'OK'), **result)
                except (Reject, KeyError, TypeError, ValueError, OverflowError, AttributeError, IndexError) as exc:
                    self.run('ROLLBACK TO business')
                    if isinstance(exc, Reject):
                        receipt = response('rejected', exc.reason, **exc.details)
                    else:
                        receipt = response('rejected', 'INVALID_INPUT', detail=str(exc))
                self.run('RELEASE business')
                receipt.update(seq=seq, minute=minute)
                self.run('UPDATE events SET receipt=? WHERE seq=?', encode(receipt), seq)
                self.run('COMMIT')
                return receipt
            finally:
                if self.db.in_transaction:
                    self.run('ROLLBACK')
        except (Reject, KeyError, TypeError, ValueError, OverflowError, AttributeError, IndexError) as exc:
            if isinstance(exc, Reject):
                return response('rejected', exc.reason, **exc.details)
            return response('rejected', 'INVALID_INPUT', detail=str(exc))
