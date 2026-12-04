"""Service intents, atomic activations and dependency-driven outages."""
import json

from . import gates, power, slots, topology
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


def _load_activation(s, p, restore=False):
    """Read-only validation for an opening (no lock required).

    Resolves the service, plan, current revision, qualified round and the
    slot/rule tables without writing.  The commit phase re-runs this against
    the latest committed state, so a round signed out (or a slot captured by
    another service) while the power waterfall is in flight cannot be hidden
    from the receipt.
    """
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
    if plan_row['revision'] != revision or ('revision' in p and integer(p['revision'], 1) != revision):
        raise Reject('STALE_REVISION', revision=revision, evidence=[plan_row['id']])
    requested_round = p.get('round')
    if requested_round is not None:
        name(requested_round)
    test = s.one('SELECT * FROM rounds WHERE revision=? AND stop IS NULL AND start IS NOT NULL', revision)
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
        exc.details.setdefault('evidence', [test['id'], version])
        raise
    return dict(key=key, plan_row=plan_row, intent=intent, row=row, revision=revision, snapshot=snapshot,
                test=test, version=version, configuration=configuration, requested=requested,
                devices=devices, restore=restore)


def _power(loaded):
    """Pure along-route power waterfall; never touches the database."""
    stages = power.calculate(loaded['snapshot'], json.loads(loaded['test']['data']),
                             loaded['devices'], loaded['intent']['transmit'])
    receivers = [item for item in stages if 'result' in item]
    evidence = [loaded['plan_row']['id'], loaded['test']['id'], loaded['version']]
    if any(item['result'] != 'PASS' for item in receivers):
        raise Reject('POWER_OUT_OF_RANGE', revision=loaded['revision'], evidence=evidence,
                     stages=stages, receivers=receivers)
    return stages, receivers, evidence


def prepare_activation(s, p, restore=False):
    """Lock-free phase: resolve every fact, check slots, run power accounting."""
    loaded = _load_activation(s, p, restore)
    # Controllable pause after the slot check and before/within the power
    # waterfall, while this connection holds no SQLite write lock.
    gates.checkpoint('power', loaded['key'])
    stages, receivers, evidence = _power(loaded)
    return dict(loaded=loaded, stages=stages, receivers=receivers, evidence=evidence)


def apply_activation(s, seq, p, restore=False):
    """Authoritative phase inside the write transaction; re-reads every fact."""
    loaded = _load_activation(s, p, restore)
    stages, receivers, evidence = _power(loaded)
    intent, snapshot, test, version, requested, devices = (
        loaded['intent'], loaded['snapshot'], loaded['test'], loaded['version'],
        loaded['requested'], loaded['devices'])
    data = dict(path=intent['path'], slot=requested, version=version, stages=stages, receivers=receivers,
                devices=devices, transmit=intent['transmit'])
    s.run('INSERT INTO openings VALUES(?,?,?,?,?,?,NULL,?)', seq, loaded['key'], loaded['revision'],
          test['id'], loaded['plan_row']['id'], seq, encode(data))
    for edge in snapshot['edges']:
        s.run('INSERT INTO dependencies VALUES(?,?,?)', seq, edge['kind'], edge['id'])
    for device in devices:
        s.run('INSERT INTO slots VALUES(?,?,?,?,NULL)', seq, device['port'], requested, seq)
    if restore:
        s.run('UPDATE outages SET stop=? WHERE service=? AND stop IS NULL', seq, loaded['key'])
    state(s, seq, loaded['key'], 'lit')
    return dict(revision=loaded['revision'], evidence=evidence, opening=seq, **data)


def end_opening(s, seq, opening):
    s.run('UPDATE openings SET stop=? WHERE id=? AND stop IS NULL',seq,opening)
    s.run('UPDATE slots SET stop=? WHERE opening=? AND stop IS NULL',seq,opening)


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


HANDLERS = {'plan': plan, 'replan': lambda s,seq,p: plan(s,seq,p,True),
            'open': lambda s, seq, p: apply_activation(s, seq, p, False),
            'restore': lambda s, seq, p: apply_activation(s, seq, p, True), 'close': close}
