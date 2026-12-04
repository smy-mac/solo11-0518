"""Whole-group spectrum activations: joint assignment, atomic rejection and later
single-service outage, close, cut and idempotent retransmission handling."""
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from fiber_spectrum import lifecycle, query, slots, store, topology
from fiber_spectrum.scenarios import Scenario

ROOT = Path(__file__).resolve().parent


class GroupTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(prefix='fiber-group-')
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'ledger.sqlite'
        self.s = store.Store(self.path, initialize=True)
        self.addCleanup(self.s.db.close)
        self.sc = Scenario(self.s)

    def write(self, action, key, *, minute=500, physical=None, **data):
        data.update(event_id=key, minute=minute)
        if physical:
            data['physical_key'] = physical
        return self.s.submit(action, data)

    def states(self):
        return {r['id']: r['state'] for r in self.s.all('SELECT * FROM services')}

    def live_slots(self):
        return {(r['port'], r['slot']) for r in
                self.s.all('SELECT port,slot FROM slots WHERE stop IS NULL')}

    def plan_ids(self):
        return {r['service']: r['id'] for r in self.s.all('SELECT id,service FROM plans')}

    def build_world(self):
        """Two qualified routes sharing one transmit port. A (long) crosses joint
        'original'; B (short) ends at the shared-segment end and never meets that joint.
        C is a queued ordinary plan on the short route."""
        self.sc.seed()
        self.sc.plant['paths']['long'] = ['left.in', 'right.out']
        self.sc.plant['paths']['short'] = ['left.in', 'left.out']
        self.sc.path('long')
        self.sc.path('short')
        long_edges = [e['id'] for e in json.loads(topology.current(self.s, 'long')['data'])['edges']]
        self.assertEqual(long_edges, ['left', 'original', 'right'])
        short_edges = [e['id'] for e in json.loads(topology.current(self.s, 'short')['data'])['edges']]
        self.assertEqual(short_edges, ['left'])
        self.sc.measure('long', 'long.round')
        self.sc.measure('short', 'short.round')
        ports = {
            'wave.tx': dict(allowed=[4, 5, 7, 8, 9], exclusive=[[4, 5], [7, 8]]),
            'long.rx': dict(allowed=list(range(16)), exclusive=[]),
            'short.rx': dict(allowed=list(range(16)), exclusive=[]),
        }
        paths = {
            'long': [dict(port='wave.tx', anchor='left.in', role='tx', order=0),
                     dict(port='long.rx', anchor='right.out', role='rx', order=0,
                          loss=6, limits=[-4200, -4000])],
            'short': [dict(port='wave.tx', anchor='left.in', role='tx', order=0),
                      dict(port='short.rx', anchor='left.out', role='rx', order=0,
                           loss=6, limits=[-4200, -4000])],
        }
        self.assertEqual(
            self.sc.act('spectrum.publish', version='wave', ports=ports, paths=paths)['reason'], 'OK')
        self.sc.plan('A', 'long', version='wave', slot=4)
        self.sc.plan('B', 'short', version='wave', slot=5)
        self.sc.plan('C', 'short', version='wave', slot=8)
        return self.plan_ids()

    def group_payload(self, plans, *, a_slots=(4, 7, 9), key='grp1', minute=600):
        return dict(event_id=key, minute=minute, physical_key=key + '.phys', members=[
            dict(service='A', plan=plans['A'], round='long.round', slots=list(a_slots)),
            dict(service='B', plan=plans['B'], round='short.round', slots=[5])])

    def test_group_opens_jointly_and_default_rule_picks_seven(self):
        plans = self.build_world()
        before = self.s.one('SELECT MAX(seq) AS m FROM events')['m']
        receipt = self.s.submit('spectrum.open_group', self.group_payload(plans))
        self.assertEqual(receipt['result'], 'accepted')
        self.assertEqual(receipt['reason'], 'GROUP_OPENED')
        # Default rule: least movement in listed fallback order, request-order members.
        self.assertEqual(receipt['assignment'],
                         [dict(service='A', plan_slot=4, slot=7),
                          dict(service='B', plan_slot=5, slot=5)])
        group_seq = receipt['seq']
        self.assertGreater(group_seq, before)
        members = {m['service']: m for m in receipt['members']}
        self.assertEqual(set(members), {'A', 'B'})
        for service, slot in (('A', 7), ('B', 5)):
            m = members[service]
            self.assertEqual(m['slot'], slot)                      # actual slot carried per member
            self.assertEqual(m['revision'], self.plan_revision(service))
            self.assertTrue(all(r['result'] == 'PASS' for r in m['receivers']))
            view = query.show(self.s, opening=m['opening'])         # independent, auditable opening
            self.assertTrue(view['verified'])
            self.assertEqual(json.loads(self.s.require(
                'SELECT data FROM openings WHERE id=?', m['opening'])['data'])['slot'], slot)
        # Both openings are one event: no one-lit intermediate sequence exists.
        starts = {o['service']: o['start'] for o in
                  self.s.all('SELECT service,start FROM openings')}
        self.assertEqual(starts, {'A': group_seq, 'B': group_seq})
        self.assertEqual(self.states(), {'A': 'lit', 'B': 'lit', 'C': 'draft'})
        self.assertEqual(self.live_slots(),
                         {('wave.tx', 7), ('long.rx', 7), ('wave.tx', 5), ('short.rx', 5)})
        before_view = query.show(self.s, before=group_seq)
        self.assertEqual([o for o in before_view['openings'] if o['service'] in ('A', 'B')], [])
        self.assertTrue(all(h['state'] != 'lit' for h in before_view['service_history']
                            if h['service'] in ('A', 'B')))
        after_view = query.show(self.s, before=group_seq + 1)
        self.assertEqual({s['id']: s['state'] for s in after_view['services']},
                         {'A': 'lit', 'B': 'lit', 'C': 'draft'})

    def plan_revision(self, service):
        return self.s.require('SELECT revision FROM plans WHERE service=? ORDER BY id DESC LIMIT 1',
                              service)['revision']

    def test_limited_request_rejected_while_each_member_opens_alone(self):
        plans = self.build_world()
        bad = self.write('spectrum.open_group', 'grp-bad', physical='grp-bad.phys', minute=600,
                         members=[dict(service='A', plan=plans['A'], round='long.round', slots=[4]),
                                  dict(service='B', plan=plans['B'], round='short.round', slots=[5])])
        self.assertEqual(bad['result'], 'rejected')
        self.assertEqual(bad['reason'], 'GROUP_SLOT_CONFLICT')
        self.assertEqual(bad['members'], ['A', 'B'])
        # Nothing lit, no new occupancy recorded anywhere.
        self.assertEqual(self.states(), {'A': 'draft', 'B': 'draft', 'C': 'draft'})
        self.assertEqual(self.s.all('SELECT * FROM slots'), [])
        self.assertEqual(self.s.all('SELECT * FROM openings'), [])
        # The same members each pass the single-entry gates on their own.
        alone_a = self.write('spectrum.open', 'open-a', physical='open-a.phys', minute=601,
                             service='A', plan=plans['A'], round='long.round')
        self.assertEqual(alone_a['result'], 'accepted')
        self.assertEqual(alone_a['slot'], 4)

    def test_sealed_checkout_round_blocks_the_whole_group(self):
        plans = self.build_world()
        revision = topology.current(self.s, 'short')['id']
        # A normal supplementary measurement seals the current round without lighting anyone.
        suspended = self.write('trace.retest', 'retest-b', minute=550, round='short.redo',
                               revision=revision, previous='short.round')
        self.assertFalse(suspended['eligible'])
        blocked = self.s.submit('spectrum.open_group', self.group_payload(plans))
        self.assertEqual(blocked['result'], 'rejected')
        self.assertEqual(blocked['reason'], 'STALE_TEST')
        self.assertEqual(self.s.all('SELECT * FROM slots'), [])
        self.assertTrue(all(r['state'] == 'draft' for r in self.s.all('SELECT * FROM services')))

    def test_cut_darkens_only_long_route_then_close_and_resend(self):
        plans = self.build_world()
        group = self.s.submit('spectrum.open_group', self.group_payload(plans))
        group_seq = group['seq']
        openings = {m['service']: m['opening'] for m in group['members']}
        # Normal physical cut at the joint only A crosses.
        cut = self.write('splice.cut', 'cut1', physical='cut1.phys', minute=602, joint='original')
        self.assertEqual(cut['dark'], ['A'])
        self.assertEqual(self.states(), {'A': 'dark', 'B': 'lit', 'C': 'draft'})
        # A's whole-route occupancy ends; B is still carried by its own opening on slot 5.
        self.assertEqual(self.live_slots(), {('wave.tx', 5), ('short.rx', 5)})
        a_view = query.show(self.s, service='A')
        self.assertEqual(a_view['openings'][0]['stop'], cut['seq'])
        self.assertEqual(a_view['outages'][0]['opening'], openings['A'])
        self.assertTrue(query.show(self.s, opening=openings['A'])['outages'][0]['dependency_verified'])
        b_view = query.show(self.s, service='B')
        self.assertIsNone(b_view['openings'][0]['stop'])
        # B is retired through the ordinary close entry using its opening number.
        closed = self.write('spectrum.close', 'close-b', minute=603,
                            service='B', opening=openings['B'])
        self.assertEqual(closed['state'], 'closed')
        self.assertEqual(closed['evidence'], [openings['B']])
        self.assertEqual(self.live_slots(), set())
        # Reopen the ledger and resend the identical group request: the original receipt
        # comes back and the ended occupancies never reappear.
        self.s.db.close()
        with store.Store(self.path) as reopened:
            again = reopened.submit('spectrum.open_group', self.group_payload(plans))
            self.assertEqual(again, group)
            self.assertEqual(reopened.one('SELECT COUNT(*) c FROM slots WHERE stop IS NULL')['c'], 0)
            self.assertEqual(reopened.one("SELECT COUNT(*) c FROM events WHERE action='spectrum.open_group'")['c'], 1)
            self.assertEqual(reopened.one('SELECT COUNT(*) c FROM openings')['c'], 2)
        self.s = store.Store(self.path)
        self.addCleanup(self.s.db.close)
        self.assertEqual(group_seq, group['seq'])

    def test_consequence_of_default_rule_queued_c_is_blocked(self):
        plans = self.build_world()
        group = self.s.submit('spectrum.open_group', self.group_payload(plans))
        self.assertEqual(group['assignment'][0]['slot'], 7)
        # The next ordinary, already-qualified plan C wants slot 8 on the same transmit
        # port: 7 and 8 are a listed exclusive pair, so the normal open entry refuses it.
        c = self.write('spectrum.open', 'open-c', physical='open-c.phys', minute=601,
                       service='C', plan=plans['C'], round='short.round')
        self.assertEqual(c['reason'], 'SLOT_CONFLICT')
        self.assertEqual((c['port'], c['occupied'], c['requested']), ('wave.tx', 7, 8))
        self.assertEqual(self.states()['C'], 'draft')

    def test_group_payload_validation(self):
        plans = self.build_world()
        base = self.group_payload(plans)
        for label, mutate, reason in [
            ('single member', lambda p: p.update(members=p['members'][:1]), 'GROUP_REQUIRES_TWO'),
            ('duplicate member', lambda p: p['members'].append(dict(p['members'][0])), 'DUPLICATE_GROUP_MEMBER'),
            ('empty choices', lambda p: p['members'][0].update(slots=[]), 'EMPTY_SLOT_CHOICE'),
            ('plan slot missing', lambda p: p['members'][0].update(slots=[7, 9]), 'SLOT_PLAN_MISMATCH'),
        ]:
            with self.subTest(label):
                payload = json.loads(json.dumps(base))
                payload['event_id'] = f'grp-{label.replace(" ", "-")}'
                payload['physical_key'] = payload['event_id'] + '.phys'
                mutate(payload)
                receipt = self.s.submit('spectrum.open_group', payload)
                self.assertEqual(receipt['reason'], reason, receipt)
                self.assertEqual(self.s.all('SELECT * FROM slots'), [])

    def test_legacy_ledger_migrates_and_keeps_single_open_numbers(self):
        # Build a ledger with the original openings->events foreign key, then reopen it.
        self.build_world()
        self.assertEqual(self.s.one('SELECT COUNT(*) c FROM plans')['c'], 3)
        self.s.db.close()
        legacy = sqlite3.connect(self.path)
        try:
            legacy.execute('PRAGMA foreign_keys=OFF')
            legacy.execute('BEGIN')
            legacy.execute('CREATE TABLE openings_old AS SELECT * FROM openings')
            legacy.execute('DROP TABLE openings')
            legacy.execute('''CREATE TABLE openings(id INTEGER PRIMARY KEY REFERENCES events,
                service TEXT REFERENCES services, revision INTEGER REFERENCES revisions,
                round TEXT REFERENCES rounds, plan INTEGER REFERENCES plans,
                start INTEGER REFERENCES events, stop INTEGER REFERENCES events, data TEXT)''')
            legacy.execute('INSERT INTO openings SELECT * FROM openings_old')
            legacy.execute('DROP TABLE openings_old')
            legacy.execute('CREATE UNIQUE INDEX one_opening ON openings(service) WHERE stop IS NULL')
            legacy.commit()
            legacy.execute('PRAGMA foreign_keys=ON')
        finally:
            legacy.close()
        migrated = store.Store(self.path)
        self.addCleanup(migrated.db.close)
        ddl = migrated.one("SELECT sql FROM sqlite_master WHERE type='table' AND name='openings'")['sql']
        self.assertNotIn('PRIMARY KEY REFERENCES events', ddl)
        # A subsequent single open still works and its opening id equals its event seq.
        plans = {r['service']: r['id'] for r in migrated.all('SELECT id,service FROM plans')}
        self.assertEqual(set(plans), {'A', 'B', 'C'})
        receipt = migrated.submit('spectrum.open', dict(event_id='open-c', minute=700, physical_key='open-c.phys',
                                                        service='C', plan=plans['C'], round='short.round'))
        self.assertEqual(receipt['result'], 'accepted')
        row = migrated.require('SELECT id,start FROM openings WHERE service=?', 'C')
        self.assertEqual(row['id'], row['start'])
        self.assertTrue(query.show(migrated, opening=row['id'])['verified'])


if __name__ == '__main__':
    unittest.main()
