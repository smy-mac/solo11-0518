"""Service intents, atomic activations and dependency-driven outages."""
import json

from . import power, slots, topology
from .store import Reject, encode, integer, name, sequence


def state(s, seq, service, value):
    s.run('UPDATE services SET state=? WHERE id=?', value, service)
    s.run('INSERT INTO service_history VALUES(?,?,?)', service, seq, value)


def plan(s, seq, p, replan=False):
    key, path, version = (name(p[k]) for k in ('service','path','version'))
    requested = slots.slot(p['slot'])
    revision = topology.current(s, path)
    if 'revision' in p and integer(p['revision'], 1) != revision['id']:
        raise Reject('STALE_REVISION', revision=revision['id'])
    rules = json.loads(s.require('SELECT data FROM rule_versions WHERE id=?', version, reason='UNKNOWN_RULE_VERSION')['data'])
    if path not in rules['paths']:
        raise Reject('CONFIG_PATH_MISMATCH')
    ports = [d['port'] for d in rules['paths'][path]]
    if 'ports' in p:
        given = list(map(name, sequence(p['ports'])))
        if len(given) != len(ports) or set(given) != set(ports):
            raise Reject('PORT_BINDING_MISMATCH')
    if 'work' in p:
        s.require('SELECT id FROM splice_plans WHERE id=? LIMIT 1', name(p['work']), reason='UNKNOWN_WORK')
    old = s.one('SELECT state FROM services WHERE id=?', key)
    if replan and (not old or old['state'] not in ('draft','dark')):
        raise Reject('SERVICE_NOT_PENDING')
    if not replan and old:
        raise Reject('SERVICE_EXISTS')
    if not old:
        s.run('INSERT INTO services VALUES(?,?)', key, 'draft')
        state(s, seq, key, 'draft')
    data = dict(path=path, slot=requested, ports=ports, transmit=integer(p['transmit']))
    if 'work' in p:
        data['work'] = p['work']
    s.run('INSERT INTO plans VALUES(?,?,?,?,?)', seq, key, revision['id'], version, encode(data))
    return dict(revision=revision['id'], evidence=[seq,version], plan=seq, **data)


def activation(s, seq, p, restore=False):
    key = name(p['service'])
    service = s.require('SELECT * FROM services WHERE id=?', key, reason='UNKNOWN_SERVICE')
    if service['state'] != ('dark' if restore else 'draft'):
        raise Reject('SERVICE_STATE', state=service['state'])
    plan_row = s.require('SELECT * FROM plans WHERE service=? ORDER BY id DESC LIMIT 1', key)
    if 'plan' in p and integer(p['plan'], 1) != plan_row['id']:
        raise Reject('STALE_PLAN', evidence=[plan_row['id']])
    intent = json.loads(plan_row['data'])
    row = topology.current(s, intent['path'])
    revision = row['id']
    snapshot = json.loads(row['data'])
    if snapshot['status'] != 'effective':
        raise Reject('PATH_DISCONNECTED', revision=revision, evidence=[plan_row['id']], path_status=snapshot)
    if plan_row['revision'] != revision or ('revision' in p and integer(p['revision'],1) != revision):
        raise Reject('STALE_REVISION', revision=revision, evidence=[plan_row['id']])
    requested_round = p.get('round')
    if requested_round is not None:
        name(requested_round)
    test = current_test(s, revision)
    if test is None or (requested_round is not None and requested_round != test['id']):
        raise Reject('STALE_TEST' if requested_round is not None else 'NO_QUALIFIED_TEST', revision=revision,
                     evidence=[v for v in (requested_round, test['id'] if test else None) if v is not None])
    version = plan_row['version']
    configuration = json.loads(s.require('SELECT data FROM rule_versions WHERE id=?', version)['data'])
    requested = intent['slot']
    if 'slot' in p and slots.slot(p['slot']) != requested:
        raise Reject('SLOT_PLAN_MISMATCH', revision=revision)
    try:
        devices = slots.resolve_devices(snapshot, configuration['paths'][intent['path']])
        slots.check(s, version, configuration['ports'], devices, requested, p.get('port_slots'))
    except Reject as exc:
        exc.details.setdefault('revision', revision)
        exc.details.setdefault('evidence', [test['id'],version])
        raise
    stages = power.calculate(snapshot, json.loads(test['data']), devices, intent['transmit'])
    receivers = [item for item in stages if 'result' in item]
    evidence = [plan_row['id'],test['id'],version]
    if any(item['result'] != 'PASS' for item in receivers):
        raise Reject('POWER_OUT_OF_RANGE', revision=revision, evidence=evidence, stages=stages, receivers=receivers)
    data = dict(path=intent['path'], slot=requested, version=version, stages=stages, receivers=receivers,
                devices=devices, transmit=intent['transmit'])
    s.run('INSERT INTO openings VALUES(?,?,?,?,?,?,NULL,?)', seq,key,revision,test['id'],plan_row['id'],seq,encode(data))
    for edge in snapshot['edges']:
        s.run('INSERT INTO dependencies VALUES(?,?,?)', seq,edge['kind'],edge['id'])
    for device in devices:
        s.run('INSERT INTO slots VALUES(?,?,?,?,NULL)',seq,device['port'],requested,seq)
    if restore:
        s.run('UPDATE outages SET stop=? WHERE service=? AND stop IS NULL',seq,key)
    state(s, seq, key, 'lit')
    return dict(revision=revision, evidence=evidence, opening=seq, **data)


def end_opening(s, seq, opening):
    s.run('UPDATE openings SET stop=? WHERE id=? AND stop IS NULL',seq,opening)
    s.run('UPDATE slots SET stop=? WHERE opening=? AND stop IS NULL',seq,opening)
    for row in s.all('SELECT id FROM moves WHERE opening=? AND stop IS NULL', opening):
        s.run('UPDATE moves SET stop=? WHERE id=?', seq, row['id'])
        s.run('UPDATE move_slots SET stop=? WHERE move=? AND stop IS NULL', seq, row['id'])


def current_test(s, revision):
    return s.one('SELECT * FROM rounds WHERE revision=? AND stop IS NULL AND start IS NOT NULL', revision)


def move(s, seq, p):
    """Connect the replacement carrier on the target slot; the original opening keeps serving."""
    key = name(p['service'])
    service = s.require('SELECT * FROM services WHERE id=?', key, reason='UNKNOWN_SERVICE')
    if service['state'] != 'lit':
        raise Reject('SERVICE_STATE', state=service['state'])
    opening = s.require('SELECT * FROM openings WHERE service=? AND stop IS NULL', key, reason='UNKNOWN_OPENING')
    if 'opening' in p and integer(p['opening'], 1) != opening['id']:
        raise Reject('STALE_OPENING', evidence=[opening['id']])
    pending = s.one('SELECT id FROM moves WHERE service=? AND stop IS NULL', key)
    if pending:
        raise Reject('MOVE_PENDING', evidence=[pending['id']])
    basis = json.loads(opening['data'])
    requested = slots.slot(p['slot'])
    if requested == basis['slot']:
        raise Reject('SLOT_UNCHANGED', slot=requested)
    path = basis['path']
    row = topology.current(s, path)
    revision = row['id']
    snapshot = json.loads(row['data'])
    if snapshot['status'] != 'effective':
        raise Reject('PATH_DISCONNECTED', revision=revision, evidence=[opening['id']], path_status=snapshot)
    if 'revision' in p and integer(p['revision'], 1) != revision:
        raise Reject('STALE_REVISION', revision=revision, evidence=[opening['id']])
    requested_round = p.get('round')
    if requested_round is not None:
        name(requested_round)
    test = current_test(s, revision)
    if test is None or (requested_round is not None and requested_round != test['id']):
        raise Reject('STALE_TEST' if requested_round is not None else 'NO_QUALIFIED_TEST', revision=revision,
                     evidence=[v for v in (requested_round, test['id'] if test else None) if v is not None])
    version = basis['version']
    configuration = json.loads(s.require('SELECT data FROM rule_versions WHERE id=?', version)['data'])
    devices = slots.resolve_devices(snapshot, configuration['paths'][path])
    try:
        slots.check(s, version, configuration['ports'], devices, requested, p.get('port_slots'))
    except Reject as exc:
        exc.details.setdefault('revision', revision)
        exc.details.setdefault('evidence', [test['id'], version])
        raise
    stages = power.calculate(snapshot, json.loads(test['data']), devices, basis['transmit'])
    receivers = [item for item in stages if 'result' in item]
    evidence = [opening['id'], test['id'], version]
    if any(item['result'] != 'PASS' for item in receivers):
        raise Reject('POWER_OUT_OF_RANGE', revision=revision, evidence=evidence, stages=stages, receivers=receivers)
    data = dict(path=path, slot=requested, version=version, revision=revision, round=test['id'],
                stages=stages, receivers=receivers, devices=devices, transmit=basis['transmit'])
    s.run('INSERT INTO moves VALUES(?,?,?,?,?,?,NULL,?)', seq, key, opening['id'], requested, test['id'], seq, encode(data))
    for device in devices:
        s.run('INSERT INTO move_slots VALUES(?,?,?,?,NULL)', seq, device['port'], requested, seq)
    return dict(data, reason='CONNECTED', revision=revision, evidence=evidence, move=seq, opening=opening['id'])


def confirm(s, seq, p):
    """Receiver-confirmed takeover: the connected slot replaces the original one in this submission."""
    key = name(p['service'])
    service = s.require('SELECT * FROM services WHERE id=?', key, reason='UNKNOWN_SERVICE')
    if service['state'] != 'lit':
        raise Reject('SERVICE_STATE', state=service['state'])
    move_id = integer(p['move'], 1)
    carrier = s.require('SELECT * FROM moves WHERE id=?', move_id, reason='UNKNOWN_MOVE')
    if carrier['service'] != key:
        raise Reject('MOVE_SERVICE_MISMATCH', move=move_id)
    if carrier['stop'] is not None:
        raise Reject('MOVE_ENDED', move=move_id)
    opening = s.require('SELECT * FROM openings WHERE service=? AND stop IS NULL', key, reason='UNKNOWN_OPENING')
    if integer(p['opening'], 1) != carrier['opening'] or opening['id'] != carrier['opening']:
        raise Reject('STALE_OPENING', evidence=[carrier['opening']])
    basis = json.loads(carrier['data'])
    path = basis['path']
    row = topology.current(s, path)
    revision = row['id']
    snapshot = json.loads(row['data'])
    if snapshot['status'] != 'effective':
        raise Reject('PATH_DISCONNECTED', revision=revision, evidence=[move_id], path_status=snapshot)
    requested_round = name(p['round'])
    test = current_test(s, revision)
    if test is None or requested_round != test['id']:
        raise Reject('STALE_TEST', revision=revision,
                     evidence=[v for v in (requested_round, test['id'] if test else None) if v is not None])
    version = basis['version']
    configuration = json.loads(s.require('SELECT data FROM rule_versions WHERE id=?', version)['data'])
    devices = slots.resolve_devices(snapshot, configuration['paths'][path])
    stages = power.calculate(snapshot, json.loads(test['data']), devices, basis['transmit'])
    receivers = [item for item in stages if 'result' in item]
    evidence = [opening['id'], move_id, test['id'], version]
    if any(item['result'] != 'PASS' for item in receivers):
        raise Reject('POWER_OUT_OF_RANGE', revision=revision, evidence=evidence, stages=stages, receivers=receivers)
    handover = dict(opening=opening['id'], move=move_id)
    data = dict(path=path, slot=carrier['slot'], version=version, stages=stages, receivers=receivers,
                devices=devices, transmit=basis['transmit'], handover=handover)
    s.run('UPDATE openings SET stop=? WHERE id=?', seq, opening['id'])
    s.run('UPDATE slots SET stop=? WHERE opening=? AND stop IS NULL', seq, opening['id'])
    s.run('UPDATE moves SET stop=? WHERE id=?', seq, move_id)
    s.run('UPDATE move_slots SET stop=? WHERE move=? AND stop IS NULL', seq, move_id)
    s.run('INSERT INTO openings VALUES(?,?,?,?,?,?,NULL,?)', seq, key, revision, test['id'], opening['plan'], seq, encode(data))
    for edge in snapshot['edges']:
        s.run('INSERT INTO dependencies VALUES(?,?,?)', seq, edge['kind'], edge['id'])
    for device in devices:
        s.run('INSERT INTO slots VALUES(?,?,?,?,NULL)', seq, device['port'], carrier['slot'], seq)
    return dict(data, reason='TOOK_OVER', revision=revision, evidence=evidence, opening=seq, move=move_id)


def darken(s, seq, kind, edge, **details):
    affected = s.all('''SELECT o.* FROM openings o JOIN dependencies d ON d.opening=o.id
                        WHERE o.stop IS NULL AND d.kind=? AND d.edge=? ORDER BY o.service''',kind,edge)
    cause = encode(dict(kind=kind, edge=edge, **details))
    for row in affected:
        end_opening(s,seq,row['id'])
        s.run('INSERT INTO outages VALUES(?,?,?,NULL,?)',row['service'],row['id'],seq,cause)
        state(s,seq,row['service'],'dark')
    return [row['service'] for row in affected]


def close(s, seq, p):
    key = name(p['service'])
    service = s.require('SELECT * FROM services WHERE id=?', key, reason='UNKNOWN_SERVICE')
    evidence = []
    if service['state'] == 'lit':
        opening = s.require('SELECT id FROM openings WHERE service=? AND stop IS NULL',key)['id']
        if integer(p['opening'],1) != opening:
            raise Reject('STALE_OPENING', evidence=[opening])
        end_opening(s,seq,opening)
        evidence = [opening]
    elif service['state'] == 'dark':
        outage = s.require('SELECT opening FROM outages WHERE service=? AND stop IS NULL', key)
        s.run('UPDATE outages SET stop=? WHERE service=? AND stop IS NULL',seq,key)
        evidence = [outage['opening']]
    else:
        raise Reject('SERVICE_STATE', state=service['state'])
    outcome = 'retired' if service['state']=='dark' else 'closed'
    state(s,seq,key,outcome)
    return dict(reason=outcome.upper(), evidence=evidence, state=outcome)


def audit(s, opening):
    from .matching import assess_evidence
    row = s.require('SELECT * FROM openings WHERE id=?', opening, reason='UNKNOWN_OPENING')
    data = json.loads(row['data'])
    revision = s.require('SELECT * FROM revisions WHERE id=?', row['revision'])
    saved_snapshot = json.loads(revision['data'])
    path = s.require('SELECT * FROM paths WHERE id=?', revision['path'])
    snapshot = dict(status='effective', **topology.walk(topology.graph_at(s,row['start']),path['source'],path['target']))
    test = s.require('SELECT * FROM rounds WHERE id=?', row['round'])
    captures = [json.loads(s.require('SELECT data FROM captures WHERE id=?',test[k])['data']) for k in ('forward','reverse')]
    recomputed = assess_evidence(snapshot,*captures)
    config = json.loads(s.require('SELECT data FROM rule_versions WHERE id=?',data['version'])['data'])
    plan_data = json.loads(s.require('SELECT data FROM plans WHERE id=?',row['plan'])['data'])
    stages = power.calculate(snapshot,recomputed,slots.resolve_devices(snapshot,config['paths'][data['path']]), plan_data['transmit'])
    current_plan = json.loads(s.require('SELECT data FROM plans WHERE service=? ORDER BY id DESC LIMIT 1', row['service'])['data'])
    current_revision = topology.current(s,current_plan['path'])
    current_test = s.one('SELECT id,data FROM rounds WHERE revision=? AND stop IS NULL AND start IS NOT NULL', current_revision['id'])
    current_opening = s.one('SELECT id,data FROM openings WHERE service=? AND stop IS NULL', row['service'])
    outages = []
    for o in s.all('SELECT * FROM outages WHERE opening=?',opening):
        cause = json.loads(o['cause'])
        event = s.require('SELECT key,minute,payload,receipt,action FROM events WHERE seq=?',o['start'])
        dependency = s.one('SELECT 1 FROM dependencies WHERE opening=? AND kind=? AND edge=?',opening,cause['kind'],cause['edge'])
        raw = json.loads(event['payload'])
        edge_field, action = ('joint','splice.cut') if cause['kind']=='joint' else ('core','splice.break')
        verified = (bool(dependency) and event['action']==action and raw.get(edge_field)==cause['edge']
                    and (edge_field=='joint' or raw.get('distance')==cause.get('point'))
                    and row['service'] in json.loads(event['receipt'])['dark'])
        outages.append(dict(dict(o),cause=cause,event=event['key'],minute=event['minute'],dependency_verified=verified))
    return dict(opening=opening, revision=row['revision'], current_revision=current_revision['id'],
                snapshot=snapshot, current_snapshot=json.loads(current_revision['data']), round=row['round'],
                current_test=dict(id=current_test['id'],data=json.loads(current_test['data'])) if current_test else None,
                current_opening=dict(id=current_opening['id'],data=json.loads(current_opening['data'])) if current_opening else None,
                captures=[test['forward'],test['reverse']], recomputed=recomputed, stages=stages,
                verified=(snapshot==saved_snapshot and stages==data['stages']
                          and recomputed==json.loads(test['data'])), outages=outages)


HANDLERS = {'plan': plan, 'replan': lambda s,seq,p: plan(s,seq,p,True), 'open': activation,
            'restore': lambda s,seq,p: activation(s,seq,p,True), 'close': close,
            'move': move, 'confirm': confirm}
