"""Directional evidence and exact signed loss calculations."""
from collections import Counter
from fractions import Fraction
import itertools
import json

from . import gates
from .store import Reject, encode, integer, name, rational, sequence

TOLERANCE = 8
PROPAGATION = 40


def merge(intervals):
    merged = []
    for start, end in sorted(intervals):
        if merged and merged[-1][1] >= start:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return merged


def contains(intervals, distance):
    return any(a <= distance < b for a, b in intervals)


def assess_evidence(snapshot, forward, reverse):
    length = snapshot['length']
    targets = {e['id']: e['distance'] for e in snapshot['edges'] if e['kind'] == 'joint'}
    blind_f = merge(forward['blind'])
    blind_r = merge([(length-b+1, length-a+1) for a, b in reverse['blind']])
    issues = []
    common = [[max(a,c), min(b,d)] for (a,b),(c,d) in itertools.product(blind_f,blind_r) if max(a,c)<min(b,d)]
    if common:
        issues.append(dict(code='SHARED_BLIND', intervals=common))
    for kind, blind in [('forward', blind_f), ('reverse', blind_r)]:
        for edge, distance in targets.items():
            if contains(blind, distance):
                issues.append(dict(code='TARGET_BLIND', direction=kind, edge=edge, distance=distance))
    for kind, capture in [('forward', forward), ('reverse', reverse)]:
        for event in capture['events']:
            if contains(capture['blind'], event['distance']):
                issues.append(dict(code='EVENT_BLIND', direction=kind, event=event['id'], distance=event['distance']))
    candidates = []
    counts = Counter()
    for f, r, (edge, target) in itertools.product(forward['events'], reverse['events'], targets.items()):
        fd, rd = f['distance'], length-r['distance']
        if max(abs(fd-rd), abs(fd-target), abs(rd-target)) <= TOLERANCE:
            candidates.append(dict(forward=f['id'], reverse=r['id'], edge=edge, distance=target,
                                   forward_distance=fd, reverse_normalized=rd,
                                   loss=rational(Fraction(f['loss']+r['loss'], 2))))
            counts.update([('forward', f['id']), ('reverse', r['id']), ('edge', edge)])
    for side, members in [('forward', [e['id'] for e in forward['events']]),
                          ('reverse', [e['id'] for e in reverse['events']]), ('edge', targets)]:
        for member in members:
            count = counts[side, member]
            if count != 1:
                code = 'AMBIGUOUS' if count > 1 else ('MISSING_TARGET' if side == 'edge' else 'UNMATCHED_EVENT')
                issues.append(dict(code=code, participant=side, id=member, count=count))
    data = dict(qualified=not issues, issues=issues, candidates=candidates,
                normalized_blind=dict(forward=blind_f, reverse=blind_r))
    if not issues:
        from .store import fraction
        propagation = Fraction(PROPAGATION * length, 1000)
        data.update(propagation=rational(propagation),
                    total_loss=rational(propagation+sum(fraction(c['loss']) for c in candidates)))
    return data


def capture(s, seq, p):
    key = name(p['capture'])
    if s.one('SELECT 1 FROM captures WHERE id=?', key):
        raise Reject('CAPTURE_EXISTS')
    revision = integer(p['revision'], 1)
    row = s.require('''SELECT r.*, p.source,p.target FROM revisions r JOIN paths p ON r.path=p.id
                       WHERE r.id=?''', revision, reason='UNKNOWN_REVISION')
    snapshot = json.loads(row['data'])
    if row['stop'] is not None or row['start'] > seq or snapshot['status'] != 'effective':
        raise Reject('STALE_REVISION')
    direction = name(p['direction'])
    end_pair = (p['source'], p['target'])
    forward = (row['source'], row['target'])
    if direction not in ('forward','reverse') or end_pair != (forward if direction=='forward' else forward[::-1]):
        raise Reject('DIRECTION_ENDPOINTS')
    length = integer(p['length'], 1)
    if length != snapshot['length']:
        raise Reject('LENGTH_MISMATCH')
    events = [dict(id=name(e['id']), distance=integer(e['distance'], 0, length), loss=integer(e['loss']))
              for e in sequence(p['events'])]
    if len({e['id'] for e in events}) != len(events):
        raise Reject('DUPLICATE_POINT')
    blind = []
    for a,b in sequence(p['blind']):
        a = integer(a, 0, length)
        blind.append([a, integer(b, a+1, length+1)])
    data = dict(direction=direction, source=end_pair[0], target=end_pair[1], length=length,
                events=events, blind=blind)
    s.run('INSERT INTO captures VALUES(?,?,?,?)', key, seq, revision, encode(data))
    return dict(revision=revision, evidence=[key], qualification='unassessed')


def suspend(s, seq, revision):
    s.run('UPDATE rounds SET stop=? WHERE revision=? AND start IS NOT NULL AND stop IS NULL', seq, revision)


def _load_assess(s, p, retest=False):
    """Read-only validation and evidence loading (no lock required).

    Runs entirely in autocommit read mode so a retest pairing never blocks
    other submissions.  The authoritative commit phase re-runs this against
    the latest committed state, so a revision archived while a pairing is in
    flight cannot produce a round signed against a stale revision.
    """
    key, revision = name(p['round']), integer(p['revision'], 1)
    if s.one('SELECT 1 FROM rounds WHERE id=?', key):
        raise Reject('ROUND_EXISTS')
    row = s.require('SELECT * FROM revisions WHERE id=?', revision, reason='UNKNOWN_REVISION')
    previous = p.get('previous')
    if retest:
        prior = s.require('SELECT * FROM rounds WHERE id=?', name(previous), reason='UNKNOWN_ROUND')
        prior_path = s.require('SELECT path FROM revisions WHERE id=?', prior['revision'])['path']
        if row['path'] != prior_path:
            raise Reject('RETEST_PATH_MISMATCH')
        if row['stop'] is not None:
            raise Reject('STALE_REVISION')
    elif previous is not None:
        raise Reject('USE_RETEST')
    f = p.get('forward')
    r = p.get('reverse')
    pending = retest and f is None and r is None
    captures = []
    if not pending:
        for direction, ident in [('forward', f), ('reverse', r)]:
            cap = s.require('SELECT * FROM captures WHERE id=?', name(ident), reason='UNKNOWN_CAPTURE')
            data = json.loads(cap['data'])
            if (cap['revision'] != revision or data['direction'] != direction or cap['seq'] < row['start']
                    or (row['stop'] is not None and cap['seq'] >= row['stop'])):
                raise Reject('CAPTURE_REVISION_MISMATCH', capture=ident)
            if retest and (ident in (prior['forward'], prior['reverse']) or cap['seq'] <= prior['seq']):
                raise Reject('NEW_CAPTURES_REQUIRED', capture=ident)
            captures.append(data)
    return dict(key=key, revision=revision, row=row, previous=previous, prior=(prior if retest else None),
                forward=f, reverse=r, pending=pending, captures=captures)


def _evaluate_assess(loaded):
    """Pure bidirectional pairing; never touches the database."""
    if loaded['pending']:
        return dict(qualified=False, issues=[dict(code='RETEST_PENDING')])
    return assess_evidence(json.loads(loaded['row']['data']), *loaded['captures'])


def prepare_assess(s, p, retest=False):
    """Lock-free phase: validate inputs and complete the bidirectional math."""
    loaded = _load_assess(s, p, retest)
    if not loaded['pending']:
        # Controllable pause inside pairing, before any write lock is taken.
        gates.checkpoint('pairing', loaded['key'])
    data = _evaluate_assess(loaded)
    return dict(loaded=loaded, data=data, retest=retest)


def apply_assess(s, seq, p, retest=False):
    """Authoritative phase inside the write transaction; re-reads every fact."""
    loaded = _load_assess(s, p, retest)
    data = _evaluate_assess(loaded)
    key, f, r, previous = loaded['key'], loaded['forward'], loaded['reverse'], loaded['previous']
    start_seq = None
    if loaded['pending']:
        suspend(s, seq, loaded['revision'])
    else:
        if row_is_open(loaded['row']) and (retest or data['qualified']):
            suspend(s, seq, loaded['revision'])
        if row_is_open(loaded['row']) and data['qualified']:
            start_seq = seq
    s.run('INSERT INTO rounds VALUES(?,?,?,?,?,?,?,?,NULL)', key, seq, loaded['revision'], f, r, previous,
          encode(data), start_seq)
    return dict(reason='SIGNED' if data['qualified'] else 'RETEST_REQUIRED', revision=loaded['revision'],
                eligible=start_seq is not None, evidence=[v for v in (key, f, r, previous) if v is not None], **data)


def row_is_open(row):
    return row['stop'] is None


HANDLERS = {'capture': capture, 'assess': lambda s, seq, p: apply_assess(s, seq, p, False),
            'retest': lambda s, seq, p: apply_assess(s, seq, p, True)}
