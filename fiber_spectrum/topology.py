"""Physical edges, graph validation and immutable path revisions."""
from collections import defaultdict, deque
import json

from .store import Reject, encode, integer, name, sequence

TRIM = 2


def walk(edges, source, target):
    if source == target:
        raise Reject('SAME_ENDPOINT')
    adjacency = defaultdict(list)
    for edge in edges:
        adjacency[edge['a']].append(edge)
        adjacency[edge['b']].append(edge)
    # Check the entire source component, including edges beyond the intended terminal.
    seen = {source}
    identities = set()
    parent = {}
    distances = {source: 0}
    hops = {source: 0}
    queue = deque([(source, None)])
    blocked = []
    while queue:
        end, incoming = queue.popleft()
        items = sorted(adjacency[end], key=lambda edge: (edge['kind'], edge['id']))
        if len(items) > 2:
            raise Reject('BRANCH', endpoint=end, edges=[e['id'] for e in items])
        for edge in items:
            if edge is incoming:
                continue
            other = edge['b'] if end == edge['a'] else edge['a']
            identity = (edge['kind'], edge['id'])
            if identity in identities or other in seen:
                raise Reject('LOOP', endpoint=other, edge=edge['id'])
            identities.add(identity)
            if edge.get('point') is not None:
                blocked.append((end, edge))
                continue
            seen.add(other)
            parent[other] = (end, edge)
            distances[other] = distances[end] + edge['length']
            hops[other] = hops[end]+1
            queue.append((other, edge))

    def chain(end):
        out = []
        while end != source:
            previous, edge = parent[end]
            out.append((previous, end, edge))
            end = previous
        return reversed(out)

    if target not in seen:
        if blocked:
            end, edge = max(blocked, key=lambda pair: (distances[pair[0]], pair[0]))
            point = edge['point'] if end == edge['a'] else edge['length'] - edge['point']
            raise Reject('BROKEN_CORE', last_endpoint=end, edge=edge['id'], distance=distances[end]+point)
        end = max(seen, key=lambda e: (distances[e], hops[e], e))
        raise Reject('DISCONNECTED', last_endpoint=end, distance=distances[end])
    distance = 0
    result = []
    for a, b, edge in chain(target):
        result.append(dict(id=edge['id'], kind=edge['kind'], a=a, b=b, length=edge['length'], distance=distance))
        distance += edge['length']
    if not distance:
        raise Reject('NO_CORE')
    return dict(edges=result, length=distance)


def physical_graph(s):
    return [dict(row) for row in s.all('''SELECT c.id, 'core' AS kind, c.length, c.point,
        a.id AS a, b.id AS b FROM cores c JOIN ends a ON a.core=c.id
        JOIN ends b ON b.core=c.id AND a.rowid<b.rowid
        UNION ALL SELECT id,'joint',0,NULL,a,b FROM joints WHERE stop IS NULL''')]



def graph_at(s, seq):
    """Rebuild the physical graph from starting lengths and actual cuts/rejoins."""
    return [dict(row) for row in s.all('''SELECT c.id, 'core' AS kind,
        COALESCE((SELECT t.length_after FROM trims t JOIN ends e ON e.id=t.endpoint
                  WHERE e.core=c.id AND t.seq<=? ORDER BY t.seq DESC LIMIT 1), c.initial) AS length,
        CASE WHEN c.broken<=? THEN c.point END AS point, a.id AS a, b.id AS b
        FROM cores c JOIN ends a ON a.core=c.id JOIN ends b ON b.core=c.id AND a.rowid<b.rowid
        WHERE c.start<=?
        UNION ALL SELECT id,'joint',0,NULL,a,b FROM joints WHERE start<=? AND (stop IS NULL OR stop>?)''',
        seq, seq, seq, seq, seq)]

def current(s, path):
    return s.require('SELECT * FROM revisions WHERE path=? AND stop IS NULL', path, reason='UNKNOWN_PATH')


def refresh(s, seq, path, graph):
    old = s.one('SELECT * FROM revisions WHERE path=? AND stop IS NULL', path['id'])
    try:
        snapshot = dict(status='effective', **walk(graph, path['source'], path['target']))
    except Reject as exc:
        snapshot = dict(status='disconnected', reason=exc.reason, **exc.details)
    data = encode(snapshot)
    if old and old['data'] == data:
        return old['id'], snapshot
    if old:
        s.run('UPDATE revisions SET stop=? WHERE id=?', seq, old['id'])
        s.run('UPDATE rounds SET stop=? WHERE revision=? AND start IS NOT NULL AND stop IS NULL', seq, old['id'])
    revision = s.run('INSERT INTO revisions(path,start,data) VALUES(?,?,?)', path['id'], seq, data).lastrowid
    return revision, snapshot


def topology_change(s, seq, edge, action):
    s.run('INSERT INTO topology_events VALUES(?,?,?)', seq, edge, action)
    graph = physical_graph(s)
    return {p['id']: refresh(s, seq, p, graph)[0] for p in s.all('SELECT * FROM paths ORDER BY id')}


def core(s, seq, p):
    key, length = name(p['core']), integer(p['length'], 1, 2**63-1)
    rows = sequence(p['ends'])
    if len(rows) != 2 or rows[0]['id'] == rows[1]['id']:
        raise Reject('TWO_DISTINCT_ENDS_REQUIRED')
    if s.one('SELECT 1 FROM cores WHERE id=?', key):
        raise Reject('CORE_EXISTS')
    ends = [(name(end['id']), name(end['site']), integer(end['tail'], 0, 2**63-1)) for end in rows]
    for ident, _, _ in ends:
        if s.one('SELECT 1 FROM ends WHERE id=?', ident):
            raise Reject('END_EXISTS', endpoint=ident)
    s.run('INSERT INTO cores(id,length,initial,start) VALUES(?,?,?,?)', key, length, length, seq)
    for ident, site, tail in ends:
        s.run('INSERT INTO ends VALUES(?,?,?,?,?)', ident, key, site, tail, tail)
    topology_change(s, seq, key, 'core')
    return dict(evidence=[key, *(e[0] for e in ends)])


def endpoints(s, p):
    return [s.require('''SELECT e.*, c.length, c.broken FROM ends e JOIN cores c ON c.id=e.core
                         WHERE e.id=?''', name(p[k]), reason='UNKNOWN_END') for k in ('a', 'b')]


def plan(s, seq, p):
    key = name(p['work'])
    ends = endpoints(s, p)
    expected = p.get('expected_joint')
    if expected is not None:
        s.require('SELECT id FROM joints WHERE id=? AND stop IS NULL', name(expected), reason='STALE_JOINT')
    version = s.one('SELECT MAX(seq) AS seq FROM topology_events')['seq']
    s.run('INSERT INTO splice_plans VALUES(?,?,?)', key, seq, encode(dict(p, based_on=version)))
    return dict(evidence=[key, *(e['id'] for e in ends)])


def join(s, seq, p, initial=False):
    key = name(p['joint'])
    a, b = endpoints(s, p)
    if a['core'] == b['core'] or a['site'] != b['site']:
        raise Reject('INCOMPATIBLE_ENDS')
    if s.one('SELECT 1 FROM joints WHERE id=?', key):
        raise Reject('JOINT_ID_USED')
    for end in (a, b):
        if end['broken'] is not None:
            raise Reject('BROKEN_CORE', endpoint=end['id'])
        if s.one('SELECT 1 FROM joined_ends WHERE endpoint=?', end['id']):
            raise Reject('END_OCCUPIED', endpoint=end['id'])
    trim = []
    if not initial:
        for end in (a, b):
            if end['tail'] < TRIM or end['length'] <= TRIM:
                raise Reject('SHORT_TAIL' if end['tail'] < TRIM else 'SHORT_CORE', endpoint=end['id'],
                             tails={e['id']: e['tail'] for e in (a, b)})
        for end in (a, b):
            tail, length = end['tail'], end['length']
            s.run('UPDATE ends SET tail=tail-? WHERE id=?', TRIM, end['id'])
            s.run('UPDATE cores SET length=length-? WHERE id=?', TRIM, end['core'])
            s.run('INSERT INTO trims VALUES(?,?,?,?,?,?)', seq, end['id'], tail, tail-TRIM, length, length-TRIM)
            trim.append(dict(endpoint=end['id'], tail_before=tail, tail_after=tail-TRIM,
                             length_before=length, length_after=length-TRIM))
    s.run('INSERT INTO joints(id,a,b,start) VALUES(?,?,?,?)', key, a['id'], b['id'], seq)
    for end in (a, b):
        s.run('INSERT INTO joined_ends VALUES(?,?)', end['id'], key)
    return dict(evidence=[key, a['id'], b['id']], trims=trim, revisions=topology_change(s, seq, key, 'join'))


def cut(s, seq, p):
    from .lifecycle import darken
    key = name(p['joint'])
    s.require('SELECT id FROM joints WHERE id=? AND stop IS NULL', key, reason='STALE_JOINT')
    s.run('UPDATE joints SET stop=? WHERE id=?', seq, key)
    s.run('DELETE FROM joined_ends WHERE joint=?', key)
    revisions = topology_change(s, seq, key, 'cut')
    return dict(evidence=[key], revisions=revisions, dark=darken(s, seq, 'joint', key))


def break_core(s, seq, p):
    from .lifecycle import darken
    key = name(p['core'])
    row = s.require('SELECT * FROM cores WHERE id=? AND broken IS NULL', key, reason='CORE_NOT_INTACT')
    point = integer(p['distance'], 1, row['length']-1)
    s.run('UPDATE cores SET point=?,broken=? WHERE id=?', point, seq, key)
    revisions = topology_change(s, seq, key, 'break')
    return dict(evidence=[key], revisions=revisions, dark=darken(s, seq, 'core', key, point=point))


def path(s, seq, p):
    key, source, target = (name(p[k]) for k in ('path', 'source', 'target'))
    for endpoint in (source, target):
        s.require('SELECT id FROM ends WHERE id=?', endpoint, reason='UNKNOWN_END')
    graph = physical_graph(s)
    snapshot = walk(graph, source, target)
    old = s.one('SELECT * FROM paths WHERE id=?', key)
    if old and (old['source'], old['target']) != (source, target):
        raise Reject('PATH_ENDPOINTS_IMMUTABLE')
    if not old:
        s.run('INSERT INTO paths VALUES(?,?,?)', key, source, target)
    revision, _ = refresh(s, seq, dict(id=key, source=source, target=target), graph)
    return dict(revision=revision, evidence=snapshot['edges'], **snapshot)


def candidate(s, seq, p):
    key = name(p['candidate'])
    if s.one('SELECT 1 FROM candidates WHERE id=?', key):
        raise Reject('CANDIDATE_EXISTS')
    graph = []
    for edge in sequence(p['edges']):
        kind = name(edge['kind'])
        if kind not in ('core', 'joint'):
            raise Reject('UNKNOWN_EDGE_KIND')
        length = integer(edge['length'], 1) if kind == 'core' else integer(edge['length'], 0, 0)
        graph.append(dict(kind=kind, length=length, **{k: name(edge[k]) for k in ('id', 'a', 'b')}))
    try:
        source, target = name(p['source']), name(p['target'])
        ends = {e[k] for e in graph for k in ('a','b')}
        for end in (source,target):
            if end not in ends:
                raise Reject('UNKNOWN_END', endpoint=end)
        identities = set()
        for e in graph:
            identity = (e['kind'],e['id'])
            if identity in identities:
                raise Reject('LOOP', edge=e['id'])
            identities.add(identity)
        decision = dict(reason='OK', **walk(graph, source, target))
    except Reject as exc:
        decision = dict(reason=exc.reason, **exc.details)
    s.run('INSERT INTO candidates VALUES(?,?,?,?)', key, seq, encode(p), encode(decision))
    return dict(result='accepted' if decision['reason']=='OK' else 'rejected', evidence=[key], **decision)


HANDLERS = {'core': core, 'plan': plan, 'join': join, 'cut': cut, 'break': break_core,
            'path': path, 'candidate': candidate, '_initial_joint': lambda s, seq, p: join(s, seq, p, True)}
