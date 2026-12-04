"""Read persisted evidence and reconstruct a cut through the journal."""
import json

from . import matching, slots, topology
from .lifecycle import audit
from .store import integer

TABLES = {
    'events': ('seq','seq'), 'cores': ('start','id'), 'ends': (None,'id'),
    'joints': ('start','id'), 'trims': ('seq','seq,endpoint'),
    'topology_events': ('seq','seq'), 'candidates': ('seq','seq'),
    'splice_plans': ('seq','seq'), 'paths': (None,'id'), 'revisions': ('start','id'),
    'captures': ('seq','seq'), 'rounds': ('seq','seq'), 'rule_versions': ('seq','seq'),
    'port_versions': ('start','start,port'), 'services': (None,'id'),
    'service_history': ('seq','seq,service'), 'plans': ('id','id'),
    'openings': ('start','id'), 'slots': ('start','opening,port'),
    'moves': ('start','id'), 'move_slots': ('start','move,port'),
    'dependencies': ('opening','opening,kind,edge'), 'outages': ('start','start,service'),
}
JSON_COLUMNS = {'data','receipt','payload','decision','cause'}


def displayed(row, before=None):
    output = dict(row)
    for key in output.keys() & JSON_COLUMNS:
        if output[key] is not None:
            output[key] = json.loads(output[key])
    if before is not None:
        for key in ('start','stop','broken'):
            if output.get(key) is not None and output[key] >= before:
                output[key] = None
                if key=='broken':
                    output['point'] = None
    return output


def rules(s):
    return dict(scope='虚构纤路训练模型', units=dict(distance='m',loss='mdB',power='mdBm',time='minute'),
                constants=dict(trim_m=topology.TRIM, tolerance_m=matching.TOLERANCE,
                               propagation_mdB_per_km=matching.PROPAGATION,
                               slot_min=slots.SLOT_MIN,slot_max=slots.SLOT_MAX,
                               pairing='unique on all three participants', mean_divisor=2,
                               receiver_limits='closed', blind_intervals='integer half-open',
                               effective_intervals='event-position half-open'),
                versions=[displayed(r) for r in s.all('SELECT * FROM rule_versions ORDER BY seq, id')],
                ports=[displayed(r) for r in s.all('SELECT * FROM port_versions ORDER BY port,start')])


def snapshot(s, before):
    tables = {}
    for table,(clock, order) in TABLES.items():
        sql = f'SELECT * FROM {table}'
        args = ()
        if clock and before is not None:
            sql += f' WHERE {clock} < ?'
            args = (before,)
        tables[table] = [displayed(r,before) for r in s.all(sql+f' ORDER BY {order}',*args)]
    if before is None:
        return tables
    cores = {c['id']:c for c in tables['cores']}
    tables['ends'] = [e for e in tables['ends'] if e['core'] in cores]
    ends = {e['id']:e for e in tables['ends']}
    for row in cores.values():
        row['length'] = row['initial']
    for row in ends.values():
        row['tail'] = row['initial']
    for trim in tables['trims']:
        end = ends[trim['endpoint']]
        end['tail'] = trim['tail_after']
        cores[end['core']]['length'] = trim['length_after']
    states = {r['service']:r['state'] for r in tables['service_history']}
    tables['services'] = [dict(id=key,state=value) for key,value in sorted(states.items())]
    paths = {r['path'] for r in tables['revisions']}
    tables['paths'] = [p for p in tables['paths'] if p['id'] in paths]
    return tables


def show(s, *, before=None, endpoint=None, revision=None, path=None, round_id=None,
         service=None, key=None, work=None, opening=None):
    if before is not None:
        integer(before,1,2**63-1)
    s.run('BEGIN')
    try:
        data = snapshot(s,before)
        if opening is not None and before is None:
            return audit(s,opening)
        if key is not None:
            alias = s.one('SELECT seq FROM aliases WHERE key=?',key)
            physical = {p['seq'] for p in s.all('SELECT seq FROM physical WHERE key=?',key)}
            return dict(key=key, events=[e for e in data['events'] if e['key']==key or e['seq'] in physical
                                        or (alias and alias['seq']==e['seq'])])
        if endpoint is not None:
            ends = [e for e in data['ends'] if e['id']==endpoint]
            return dict(ends=ends, cores=[c for c in data['cores'] if any(c['id']==e['core'] for e in ends)],
                        trims=[t for t in data['trims'] if t['endpoint']==endpoint],
                        joints=[j for j in data['joints'] if endpoint in (j['a'],j['b'])])
        if revision is not None or path is not None or round_id is not None:
            rounds = [r for r in data['rounds'] if r['id']==round_id] if round_id is not None else data['rounds']
            ids = {r['revision'] for r in rounds}
            revisions = [r for r in data['revisions'] if (revision is None or r['id']==revision)
                         and (path is None or r['path']==path) and (round_id is None or r['id'] in ids)]
            ids = {r['id'] for r in revisions}
            evidence = {v for r in rounds for v in (r['forward'],r['reverse'])}
            return dict(revisions=revisions, rounds=[r for r in rounds if r['revision'] in ids],
                        captures=[c for c in data['captures'] if c['revision'] in ids and (round_id is None or c['id'] in evidence)])
        if work is not None:
            return dict(plans=[p for p in data['splice_plans'] if p['id']==work],
                        events=[e for e in data['events'] if e['payload'].get('work')==work])
        if service is not None or opening is not None:
            versions = [o for o in data['openings'] if (service is None or o['service']==service)
                        and (opening is None or o['id']==opening)]
            if service is None and versions:
                service = versions[0]['service']
            ids = {o['id'] for o in versions}
            moves = [m for m in data['moves'] if m['opening'] in ids]
            move_ids = {m['id'] for m in moves}
            return dict(services=[r for r in data['services'] if r['id']==service],
                        plans=[r for r in data['plans'] if r['service']==service], openings=versions,
                        slots=[r for r in data['slots'] if r['opening'] in ids],
                        moves=moves, move_slots=[r for r in data['move_slots'] if r['move'] in move_ids],
                        outages=[r for r in data['outages'] if r['opening'] in ids],
                        events=[e for e in data['events'] if e['payload'].get('service')==service and service is not None])
        return data
    finally:
        s.run('ROLLBACK')
