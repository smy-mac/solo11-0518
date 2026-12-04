"""Immutable equipment tables, physical port bindings and slot constraints."""
import json

from . import topology
from .store import Reject, encode, integer, name, sequence

SLOT_MIN, SLOT_MAX = 0, 15


def slot(value):
    return integer(value, SLOT_MIN, SLOT_MAX)


def publish(s, seq, p):
    version = name(p['version'])
    if s.one('SELECT 1 FROM rule_versions WHERE id=?', version):
        raise Reject('RULE_VERSION_EXISTS')
    rules = {}
    for port, rule in p['ports'].items():
        name(port)
        allowed = sorted({slot(n) for n in sequence(rule['allowed'])})
        pairs = set()
        for left, right in sequence(rule['exclusive']):
            a, b = sorted((slot(left), slot(right)))
            if b-a != 1 or a not in allowed or b not in allowed:
                raise Reject('INVALID_EXCLUSIVE_PAIR', port=port)
            pairs.add((a,b))
        rules[port] = dict(allowed=allowed, exclusive=sorted(pairs))
        if s.one('SELECT 1 FROM slots WHERE port=? AND stop IS NULL', port):
            raise Reject('PORT_VERSION_IN_USE', port=port)
    paths = {}
    anchors = {}
    for path, bindings in p['paths'].items():
        s.require('SELECT 1 FROM paths WHERE id=?', name(path), reason='UNKNOWN_PATH')
        devices = []
        for binding in sequence(bindings):
            port = name(binding['port'])
            if port not in rules:
                raise Reject('UNKNOWN_PORT', port=port)
            role = name(binding['role'])
            if role not in ('tx', 'rx', 'through'):
                raise Reject('INVALID_PORT_ROLE', port=port)
            anchor = name(binding['anchor'])
            anchor_kind = binding.get('anchor_kind', 'end')
            if anchor_kind not in ('end', 'joint'):
                raise Reject('INVALID_ANCHOR')
            if anchors.setdefault(port, (anchor_kind,anchor)) != (anchor_kind,anchor):
                raise Reject('PORT_ANCHOR_CONFLICT', port=port)
            table = 'ends' if anchor_kind == 'end' else 'joints'
            s.require(f'SELECT id FROM {table} WHERE id=?', anchor, reason='UNKNOWN_ANCHOR')
            device = dict(port=port, role=role, anchor=anchor, anchor_kind=anchor_kind,
                          order=integer(binding['order'], 0), loss=integer(binding.get('loss', 0), 0))
            if role == 'rx':
                low, high = binding['limits']
                device['limits'] = [integer(low), integer(high, low)]
            devices.append(device)
        if len({d['port'] for d in devices}) != len(devices):
            raise Reject('DUPLICATE_PORT')
        revision = topology.current(s, path)
        snapshot = json.loads(revision['data'])
        if snapshot['status'] == 'effective':
            resolve_devices(snapshot, devices)
        paths[path] = devices
    s.run('INSERT INTO rule_versions VALUES(?,?,?)', version, seq, encode(dict(ports=rules, paths=paths)))
    for port in rules:
        s.run('UPDATE port_versions SET stop=? WHERE port=? AND stop IS NULL', seq, port)
        s.run('INSERT INTO port_versions VALUES(?,?,?,NULL)', port, version, seq)
    return dict(evidence=[version])


def resolve_devices(snapshot, devices):
    positions = {}
    for edge in snapshot['edges']:
        distance = edge['distance']
        positions['end',edge['a']] = distance
        positions['end',edge['b']] = distance+edge['length']
        if edge['kind'] == 'joint':
            positions['joint',edge['id']] = distance
    resolved = []
    for device in devices:
        key = device['anchor_kind'], device['anchor']
        if key not in positions:
            raise Reject('PORT_OFF_PATH', port=device['port'])
        resolved.append(dict(device, distance=positions[key]))
    resolved.sort(key=lambda d: (d['distance'], d['order']))
    if len({(d['distance'],d['order']) for d in resolved}) != len(resolved):
        raise Reject('PORT_ORDER_CONFLICT')
    transmitters = [d for d in resolved if d['role']=='tx']
    if (not resolved or transmitters != resolved[:1] or transmitters[0]['distance'] != 0
            or transmitters[0]['anchor_kind'] != 'end' or transmitters[0]['anchor'] != snapshot['edges'][0]['a']
            or not any(d['role']=='rx' and d['anchor_kind']=='end' and d['anchor']==snapshot['edges'][-1]['b']
                       for d in resolved)):
        raise Reject('TERMINAL_PORTS_REQUIRED')
    return resolved


def live_slots(s, port):
    """Slots currently held on one physical port by committed, still-open activations."""
    return [row['slot'] for row in
            s.all('SELECT slot FROM slots WHERE port=? AND stop IS NULL ORDER BY slot', port)]


def port_conflict(rule, occupied, requested):
    """Same-slot clashes and listed adjacent exclusivity are judged per physical port."""
    for other in occupied:
        if other == requested or sorted((other, requested)) in rule['exclusive']:
            return other
    return None


def check(s, version, rules, devices, requested, per_port):
    ports = {d['port'] for d in devices}
    if per_port is not None:
        if not isinstance(per_port, dict) or set(per_port) != ports or any(slot(v) != requested for v in per_port.values()):
            raise Reject('WAVELENGTH_DISCONTINUITY')
    for d in devices:
        port = d['port']
        current = s.one('SELECT version FROM port_versions WHERE port=? AND stop IS NULL', port)
        if not current or current['version'] != version:
            raise Reject('STALE_RULE_VERSION', port=port, evidence=[version])
        rule = rules[port]
        if requested not in rule['allowed']:
            raise Reject('SLOT_NOT_ALLOWED', port=port)
        occupied = s.all('SELECT * FROM slots WHERE port=? AND stop IS NULL ORDER BY slot', port)
        clash = port_conflict(rule, [row['slot'] for row in occupied], requested)
        if clash is not None:
            row = next(row for row in occupied if row['slot'] == clash)
            raise Reject('SLOT_CONFLICT', port=port, occupied=clash, requested=requested,
                         evidence=[row['opening']])


HANDLERS = {'publish': publish}
