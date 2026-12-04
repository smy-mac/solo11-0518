from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from fiber_spectrum import lifecycle, matching, power, query, slots, store, topology
from fiber_spectrum.scenarios import Scenario

ROOT = Path(__file__).resolve().parent


def setUpModule():
    for module in (topology, matching, power, slots, lifecycle, store, query):
        print(module.__file__, flush=True)
        if not Path(module.__file__).resolve().is_relative_to(ROOT / 'fiber_spectrum'):
            raise AssertionError(module.__file__)


class LedgerTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(prefix='fiber-test-')
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/'ledger.sqlite'
        self.s = store.Store(self.path,initialize=True)
        self.addCleanup(self.s.db.close)
        self.sc = Scenario(self.s)

    def write(self, action, key, *, minute=100, physical=None, **data):
        data.update(event_id=key,minute=minute)
        if physical:
            data['physical_key'] = physical
        return self.s.submit(action,data)

    def states(self):
        return {r['id']:r['state'] for r in self.s.all('SELECT * FROM services')}

    def occupied(self, service):
        return self.s.all('SELECT s.port,s.slot FROM slots s JOIN openings o ON o.id=s.opening WHERE o.service=? AND s.stop IS NULL',service)

    def test_directional_boundary_and_exact_loss(self):
        self.sc.seed()
        measured = self.sc.measure('main','boundary',reverse_distance=1592)
        self.assertEqual(measured['candidates'][0]['reverse_normalized'],808)
        self.assertEqual(store.fraction(measured['candidates'][0]['loss']),70)
        self.assertEqual(store.fraction(measured['propagation']),96)
        self.assertEqual(store.fraction(measured['total_loss']),166)
        self.sc.rules('main')
        self.sc.plan('user','main')
        opening = self.sc.open('user')
        self.assertEqual(store.fraction(opening['receivers'][0]['outgoing']),-4172)
        self.assertTrue(query.show(self.s,opening=opening['opening'])['verified'])
        evidence = query.show(self.s,round_id='boundary')['captures']
        self.assertEqual(evidence[0]['data']['events'][0]['loss'],-90)
        self.assertEqual(evidence[1]['data']['events'][0]['distance'],1592)

    def test_pairing_blind_integer_boundaries_and_half_loss(self):
        self.sc.seed()
        self.sc.measure('main','edge-nine',reverse_distance=1591,expect='RETEST_REQUIRED')
        report = self.sc.measure('main','compete',forward=[dict(id='f',distance=800,loss=-90),
                                                          dict(id='g',distance=801,loss=-89)],expect='RETEST_REQUIRED')
        self.assertIn(dict(code='AMBIGUOUS',participant='reverse',id='r0',count=2),report['issues'])
        self.assertNotIn('total_loss',report)
        report = self.sc.measure('main','overlap',blind=([(0,1)],[(2400,2401)]),expect='RETEST_REQUIRED')
        self.assertIn(dict(code='SHARED_BLIND',intervals=[[0,1]]),report['issues'])
        report = self.sc.measure('main','covered',blind=([],[(1600,1601)]),expect='RETEST_REQUIRED')
        self.assertEqual({i['code'] for i in report['issues']},{'EVENT_BLIND','TARGET_BLIND'})
        report = self.sc.measure('main','half',blind=([(799,800)],[(1599,1600)]),
                                 reverse=[dict(id='r',distance=1600,loss=231)])
        self.assertEqual(report['candidates'][0]['loss'],dict(numerator=141,denominator=2))
        self.assertEqual(report['total_loss'],dict(numerator=333,denominator=2))

    def test_retest_suspension_and_historical_recalculation(self):
        self.sc.seed()
        first = self.sc.measure('main','old')
        rev = first['revision']
        self.sc.rules('main')
        self.sc.plan('incumbent','main')
        self.sc.open('incumbent')
        self.sc.plan('next','main',slot=7)
        pending = self.sc.act('trace.retest', round='pending',revision=rev,previous='old',expect='RETEST_REQUIRED')
        self.assertFalse(pending['eligible'])
        self.assertEqual(self.states()['incumbent'],'lit')
        refused = self.sc.open('next',expect='NO_QUALIFIED_TEST')
        self.sc.measure('main','new',previous='pending')
        self.sc.open('next',retry_of=refused['input_key'])
        cut = self.sc.act('splice.cut',physical=True,joint='original')
        redo = self.sc.act('trace.assess',round='archive',revision=rev,forward='old.forward',reverse='old.reverse')
        self.assertTrue(redo['qualified'])
        self.assertFalse(redo['eligible'])
        before = query.show(self.s,before=cut['seq'],service='incumbent')
        self.assertEqual(before['services'][0]['state'],'lit')
        self.assertIsNone(before['openings'][0]['stop'])
        self.assertEqual(query.show(self.s,service='incumbent')['services'][0]['state'],'dark')

    def test_candidate_and_break_with_directional_distance(self):
        self.sc.seed()
        graph = list(reversed(topology.physical_graph(self.s)))
        self.assertEqual([e['id'] for e in topology.walk(graph,'left.in','right.out')['edges']],['left','original','right'])
        branch = dict(id='branch',kind='joint',a='left.out',b='aux.in',length=0)
        loop = dict(id='loop',kind='joint',a='left.in',b='right.out',length=0)
        for key,edge,reason in [('b',branch,'BRANCH'),('l',loop,'LOOP')]:
            report = self.sc.act('splice.candidate',candidate=key,source='left.in',target='right.out',edges=graph+[edge],expect=reason)
            self.assertEqual(report['evidence'],[key])
        self.assertEqual(len(self.s.all('SELECT * FROM candidates')),2)
        self.assertEqual(len(self.s.all('SELECT * FROM joints')),1)
        for path in ('main','aux'):
            self.sc.measure(path,path)
            self.sc.rules(path)
            self.sc.plan(path,path)
            self.sc.open(path)
        event = self.sc.act('splice.break',physical=True,core='right',distance=100)
        self.assertEqual(event['dark'],['main'])
        self.assertEqual(self.states(),dict(main='dark',aux='lit'))
        result = json.loads(topology.current(self.s,'main')['data'])
        self.assertEqual((result['reason'],result['distance']),('BROKEN_CORE',900))
        self.assertTrue(self.occupied('aux'))
        open_id = query.show(self.s,service='main')['openings'][0]['id']
        self.assertTrue(query.show(self.s,opening=open_id)['outages'][0]['dependency_verified'])
        closed = self.sc.act('spectrum.close',service='main')
        self.assertEqual(closed['state'],'retired')
        self.assertEqual(query.show(self.s,service='main')['outages'][0]['stop'],closed['seq'])

    def test_short_tail_and_equal_length_new_edge_requires_measurement(self):
        self.sc.failure = True
        self.sc.short_tail()
        by_reason = {r['reason']:r for r in self.sc.log}
        self.assertEqual(by_reason['SHORT_TAIL']['tails'],{'left.out':4,'right.in':1})
        self.assertIn('STALE_TEST',by_reason)
        service = query.show(self.s,service='main')
        self.assertEqual(self.states(),dict(main='lit',aux='lit'))
        self.assertEqual(len(service['openings']),2)
        self.assertEqual(service['outages'][0]['stop'],service['openings'][1]['start'])
        self.assertEqual([query.show(self.s,opening=o['id'])['snapshot']['length'] for o in service['openings']],[2400,2400])
        self.assertEqual(query.show(self.s,endpoint='spare.in')['ends'][0]['tail'],0)
        self.assertEqual(query.show(self.s,endpoint='right.in')['ends'][0]['tail'],1)

    def test_cut_same_minute_then_capture_and_release_slot(self):
        self.sc.seed()
        rev = self.sc.measure('main','current')['revision']
        self.sc.rules('main')
        self.sc.plan('served','main')
        self.sc.open('served')
        cut = self.write('splice.cut','cut',physical='cut1',joint='original')
        cap = self.write('trace.capture','late-capture',physical='cap1',revision=rev,capture='postcut',
                         source='left.in',target='right.out',length=2400,direction='forward',events=[],blind=[])
        self.assertEqual(cap['reason'],'STALE_REVISION')
        self.assertEqual(cap['minute'],cut['minute'])
        self.assertGreater(cap['seq'],cut['seq'])
        self.assertFalse(self.occupied('served'))
        self.assertEqual(self.write('splice.join','earlier',minute=99,physical='earlier',joint='n',a='left.out',b='right.in')['reason'],'LATE_EVENT')
        joined = self.write('splice.join','join',physical='join1',joint='n',a='left.out',b='right.in')
        self.assertEqual(joined['result'],'accepted')
        self.assertEqual(json.loads(topology.current(self.s,'main')['data'])['length'],2396)
        self.assertEqual(self.write('splice.cut','cut-again',physical='cut1',joint='original'),cut)
        self.assertEqual(self.write('splice.cut','old-job',physical='cut2',joint='original')['reason'],'STALE_JOINT')
        self.assertEqual(json.loads(topology.current(self.s,'main')['data'])['length'],2396)

    def test_same_minute_cut_releases_shared_terminal_only(self):
        self.sc.seed()
        self.sc.plant['paths']['local'] = ['right.in','right.out']
        self.sc.path('local')
        self.sc.measure('main','main')
        local_rev = self.sc.measure('local','local')['revision']
        self.sc.rules('main',sharing='local')
        self.sc.plan('original','main')
        self.sc.plan('replacement','local',version='main',transmit_override=-4100)
        self.sc.open('original')
        blocked = self.sc.open('replacement',expect='SLOT_CONFLICT')
        self.assertEqual(blocked['port'],'main.rx')
        cut = self.write('splice.cut','cut',physical='cut',joint='original')
        lit = self.write('spectrum.open','open',physical='light',service='replacement',round='local',
                         retry_of=blocked['input_key'])
        self.assertEqual(lit['result'],'accepted')
        self.assertEqual(lit['revision'],local_rev)
        self.assertEqual(lit['minute'],cut['minute'])
        self.assertEqual({row['port'] for row in self.occupied('replacement')},{'local.tx','main.rx'})
        self.assertEqual(self.states(),dict(original='dark',replacement='lit'))

    def test_slot_handover_connect_confirm_and_retest_default(self):
        self.sc.seed()
        self.sc.measure('main','signed')
        self.sc.plant['paths']['local'] = ['right.in','right.out']
        self.sc.path('local')
        self.sc.measure('local','local.test')
        self.sc.rules('main',allowed=[4,5,6],exclusive=[[4,5]],sharing='local')
        self.sc.plan('A','main',slot=4)
        opened = self.sc.open('A',round='signed')
        self.sc.plan('B','local',version='main',slot=6,transmit_override=-4100)
        # Slot 5 is listed exclusive with the in-service slot 4 on main.rx: refused, nothing left behind.
        conflict = self.sc.act('spectrum.move',service='A',slot=5,physical=True,expect='SLOT_CONFLICT')
        self.assertEqual((conflict['port'],conflict['occupied'],conflict['requested']),('main.rx',4,5))
        self.assertFalse(self.s.all('SELECT * FROM moves'))
        self.assertFalse(self.s.all('SELECT * FROM move_slots'))
        self.assertEqual({r['slot'] for r in self.occupied('A')},{4})
        # Slot 6 connects: every port now holds 4 and 6 while the current opening still points at 4.
        connected = self.sc.act('spectrum.move',service='A',slot=6,physical=True)
        self.assertEqual(connected['reason'],'CONNECTED')
        self.assertEqual(connected['opening'],opened['opening'])
        self.assertEqual(connected['round'],'signed')
        self.assertEqual(connected['transmit'],opened['transmit'])
        self.assertEqual(connected['devices'],opened['devices'])
        dual = self.s.all('SELECT port,slot FROM slots WHERE stop IS NULL '
                          'UNION ALL SELECT port,slot FROM move_slots WHERE stop IS NULL')
        self.assertEqual({tuple(r) for r in dual},{(p,n) for p in ('main.tx','main.rx') for n in (4,6)})
        self.assertEqual({r['slot'] for r in self.occupied('A')},{4})
        # A normal activation sharing the receiver cannot take the connected slot.
        blocked = self.sc.open('B',round='local.test',expect='SLOT_CONFLICT')
        self.assertEqual((blocked['port'],blocked['occupied']),('main.rx',6))
        self.assertEqual(blocked['evidence'],[connected['move']])
        # Starting a retest seals the signed round; the lit service keeps its original evidence.
        revision = topology.current(self.s,'main')['id']
        self.sc.act('trace.retest',round='pending',revision=revision,previous='signed',expect='RETEST_REQUIRED')
        self.assertEqual(self.states()['A'],'lit')
        stale = self.sc.act('spectrum.confirm',service='A',opening=opened['opening'],
                            move=connected['move'],round='signed',physical=True,expect='STALE_TEST')
        self.assertEqual(stale['evidence'],['signed'])
        self.assertEqual({r['slot'] for r in self.occupied('A')},{4})
        self.assertEqual(len(self.s.all('SELECT * FROM move_slots WHERE stop IS NULL')),2)
        # Default while the retest is pending: the connected carrier stays, so B still cannot open.
        blocked_again = self.sc.open('B',round='local.test',retry_of=blocked['input_key'],expect='SLOT_CONFLICT')
        self.assertEqual(blocked_again['evidence'],[connected['move']])
        # The new round pairs but splice loss rose to 72mdB: the terminal reads -4174mdBm, no takeover.
        self.sc.measure('main','worse',previous='pending',reverse=[dict(id='r0',distance=1600,loss=234)])
        low = self.sc.act('spectrum.confirm',service='A',opening=opened['opening'],
                          move=connected['move'],round='worse',physical=True,expect='POWER_OUT_OF_RANGE')
        self.assertEqual(low['receivers'][0]['result'],'LOW')
        self.assertEqual(store.fraction(low['receivers'][0]['outgoing']),-4174)
        self.assertEqual({r['slot'] for r in self.occupied('A')},{4})
        # A fresh 70mdB round lets the same connect record take over and release slot 4 in one submission.
        self.sc.measure('main','restored',previous='worse')
        payload = dict(event_id='confirm-final',minute=1000,physical_key='confirm-final',
                       service='A',opening=opened['opening'],move=connected['move'],round='restored')
        took = self.s.submit('spectrum.confirm',payload)
        self.assertEqual(took['reason'],'TOOK_OVER')
        self.assertEqual(took['opening'],took['seq'])
        self.assertEqual(took['slot'],6)
        self.assertEqual(took['handover'],dict(opening=opened['opening'],move=connected['move']))
        self.assertEqual(took['evidence'],[opened['opening'],connected['move'],'restored','main'])
        self.assertEqual({r['slot'] for r in self.occupied('A')},{6})
        self.assertFalse(self.s.all('SELECT * FROM move_slots WHERE stop IS NULL'))
        # The takeover caused no outage; history keeps the original basis and the dual-slot interval.
        view = query.show(self.s,service='A')
        self.assertEqual(view['services'][0]['state'],'lit')
        self.assertEqual(view['outages'],[])
        self.assertEqual([o['data']['slot'] for o in view['openings']],[4,6])
        self.assertEqual(view['openings'][0]['stop'],took['seq'])
        self.assertEqual(view['openings'][1]['round'],'restored')
        self.assertEqual([(m['slot'],m['start'],m['stop']) for m in view['moves']],
                         [(6,connected['seq'],took['seq'])])
        self.assertEqual({(r['slot'],r['start'],r['stop']) for r in view['move_slots']},
                         {(6,connected['seq'],took['seq'])})
        during = query.show(self.s,before=took['seq'],service='A')
        self.assertEqual(len(during['openings']),1)
        self.assertIsNone(during['openings'][0]['stop'])
        self.assertIsNone(during['moves'][0]['stop'])
        self.assertEqual({r['slot'] for r in during['slots'] if r['stop'] is None},{4})
        self.assertEqual({r['slot'] for r in during['move_slots'] if r['stop'] is None},{6})
        before_move = query.show(self.s,before=connected['seq'],service='A')
        self.assertEqual(before_move['moves'],[])
        self.assertEqual(before_move['move_slots'],[])
        self.assertTrue(query.show(self.s,opening=took['opening'])['verified'])
        self.assertTrue(query.show(self.s,opening=opened['opening'])['verified'])
        # Resending the takeover returns the original receipt; an ended connect record cannot hand over.
        self.assertEqual(self.s.submit('spectrum.confirm',payload),took)
        ended = self.s.submit('spectrum.confirm',dict(payload,event_id='confirm-again',
                                                      physical_key='confirm-again',minute=1001))
        self.assertEqual(ended['reason'],'MOVE_ENDED')
        self.assertEqual({r['slot'] for r in self.occupied('A')},{6})

    def test_cut_during_dual_slot_single_outage_and_no_revival(self):
        self.sc.seed()
        self.sc.measure('main','signed')
        self.sc.rules('main',allowed=[4,5,6],exclusive=[[4,5]])
        self.sc.plan('A','main',slot=4)
        opened = self.sc.open('A',round='signed')
        connected = self.sc.act('spectrum.move',service='A',slot=6,physical=True)
        cut = self.sc.act('splice.cut',physical=True,joint='original')
        self.assertEqual(cut['dark'],['A'])
        self.assertEqual(self.states()['A'],'dark')
        self.assertFalse(self.occupied('A'))
        self.assertFalse(self.s.all('SELECT * FROM slots WHERE stop IS NULL'))
        self.assertFalse(self.s.all('SELECT * FROM move_slots WHERE stop IS NULL'))
        view = query.show(self.s,service='A')
        self.assertEqual(len(view['outages']),1)
        self.assertEqual(view['outages'][0]['opening'],opened['opening'])
        self.assertEqual(view['outages'][0]['cause'],dict(kind='joint',edge='original'))
        self.assertEqual(view['moves'][0]['stop'],cut['seq'])
        late = self.sc.act('spectrum.confirm',service='A',opening=opened['opening'],
                           move=connected['move'],round='signed',physical=True,expect='SERVICE_STATE')
        self.assertEqual(late['state'],'dark')
        self.assertFalse(self.s.all('SELECT * FROM slots WHERE stop IS NULL'))
        self.assertFalse(self.s.all('SELECT * FROM move_slots WHERE stop IS NULL'))
        self.assertEqual(len(query.show(self.s,service='A')['outages']),1)

    def test_close_releases_pending_move_slots(self):
        self.sc.seed()
        self.sc.measure('main','signed')
        self.sc.rules('main',allowed=[4,5,6],exclusive=[[4,5]])
        self.sc.plan('A','main',slot=4)
        opened = self.sc.open('A',round='signed')
        self.sc.act('spectrum.move',service='A',slot=6,physical=True)
        closed = self.sc.act('spectrum.close',service='A',opening=opened['opening'])
        self.assertEqual(closed['reason'],'CLOSED')
        self.assertFalse(self.s.all('SELECT * FROM slots WHERE stop IS NULL'))
        self.assertFalse(self.s.all('SELECT * FROM move_slots WHERE stop IS NULL'))
        self.assertFalse(self.s.all('SELECT * FROM moves WHERE stop IS NULL'))

    def test_ledger_without_handover_tables_keeps_working(self):
        self.sc.seed()
        self.sc.measure('main','baseline')
        self.sc.rules('main')
        self.sc.plan('user','main')
        self.sc.open('user')
        self.s.run('DROP TABLE move_slots')
        self.s.run('DROP TABLE moves')
        self.s.db.close()
        self.s = store.Store(self.path)
        self.addCleanup(self.s.db.close)
        self.sc.s = self.s
        self.assertEqual(self.s.all('SELECT * FROM moves'),[])
        self.assertEqual(self.states()['user'],'lit')
        self.assertEqual(len(self.occupied('user')),2)
        cut = self.sc.act('splice.cut',physical=True,joint='original')
        self.assertEqual(cut['dark'],['user'])
        self.sc.act('splice.join',physical=True,joint='rejoined',a='left.out',b='right.in')
        self.sc.measure('main','rejoined')
        self.sc.plan('user','main',replan=True)
        self.sc.open('user',restore=True,round='rejoined')
        self.assertEqual(self.states()['user'],'lit')
        self.assertEqual({r['slot'] for r in self.occupied('user')},{5})

    def test_normalizes_equivalent_rational_retransmissions(self):
        self.sc.seed()
        data = dict(work='regular',a='left.out',b='right.in',note={'numerator':2,'denominator':4})
        first = self.write('splice.plan','rational',**data)
        data['note'] = {'denominator':-2,'numerator':-1}
        second = self.write('splice.plan','rational',**data)
        self.assertEqual(first,second)
        self.assertEqual(first['result'],'accepted')

    def test_last_port_failures_and_alternate_actual_measurement(self):
        self.sc.failure = True
        self.sc.last_port()
        bad = next(r for r in self.sc.log if r['reason']=='SLOT_CONFLICT')
        self.assertEqual((bad['port'],bad['occupied']),('main.rx',6))
        self.assertEqual(self.occupied('subscriber')[0]['slot'],5)
        self.assertEqual({r['port'] for r in self.occupied('subscriber')},{'aux.rx','aux.tx'})
        self.assertEqual(self.states()['incumbent'],'lit')
        historical = query.show(self.s,before=bad['seq']+1,service='subscriber')
        self.assertEqual(historical['slots'],[])
        self.assertEqual(query.show(self.s,service='subscriber')['openings'][0]['round'],'aux.test')

    def test_all_receivers_and_version_rules(self):
        self.sc.seed()
        self.sc.measure('main','main')
        self.sc.rules('main',version='terminal',low=True)
        self.sc.plan('user','main',version='terminal')
        bad = self.sc.open('user',expect='POWER_OUT_OF_RANGE')
        self.assertEqual(bad['receivers'][0]['result'],'LOW')
        self.assertEqual(store.fraction(bad['receivers'][0]['outgoing']),-4172)
        self.sc.rules('main',version='middle',middle=True)
        self.sc.open('user',expect='STALE_RULE_VERSION')
        self.sc.plan('user','main',version='middle',replan=True)
        bad = self.sc.open('user',expect='POWER_OUT_OF_RANGE')
        self.assertEqual([r['result'] for r in bad['receivers']],['HIGH','PASS'])
        self.assertFalse(self.occupied('user'))
        self.sc.rules('main')
        self.sc.plan('user','main',replan=True)
        self.sc.open('user')
        result = self.write('spectrum.publish','change',version='X',ports={'main.rx':{'allowed':[5],'exclusive':[]}},paths={})
        self.assertEqual(result['reason'],'PORT_VERSION_IN_USE')

    def test_concurrent_cutbacks_and_slots(self):
        self.sc.seed()
        self.sc.act('splice.cut',physical=True,joint='original')
        results = self.race('splice.join',[dict(joint='j1',a='left.out',b='right.in'),
                                          dict(joint='j2',a='left.out',b='spare.in')],minute=8)
        self.assertCountEqual([r['reason'] for r in results],['OK','END_OCCUPIED'])
        self.assertEqual(len(self.s.all('SELECT * FROM trims')),2)
        self.assertEqual(query.show(self.s,endpoint='left.out')['ends'][0]['tail'],0)
        # The independent direct path is available regardless of which join won.
        self.sc.counter=8
        self.sc.plant['paths']['secondary'] = self.sc.plant['paths']['aux']
        self.sc.path('secondary')
        self.sc.measure('aux','aux')
        self.sc.measure('secondary','secondary')
        self.sc.rules('aux',sharing='secondary')
        self.sc.plan('one','aux')
        self.sc.plan('two','secondary',version='aux')
        results = self.race('spectrum.open',[dict(service='one'),dict(service='two')],minute=100)
        self.assertCountEqual([r['reason'] for r in results],['OK','SLOT_CONFLICT'])
        self.assertEqual(next(r['port'] for r in results if r['reason']=='SLOT_CONFLICT'),'aux.rx')
        self.assertEqual(len(self.s.all('SELECT * FROM slots')),2)
        self.sc.counter=100
        self.sc.plan('three','aux',slot=6)
        self.sc.open('three',port_slots={'aux.tx':6,'aux.rx':5},expect='WAVELENGTH_DISCONTINUITY')
        self.assertFalse(self.occupied('three'))
        self.sc.open('three',port_slots={'aux.tx':6,'aux.rx':6})
        self.assertEqual({r['slot'] for r in self.s.all('SELECT * FROM slots')},{5,6})

    def race(self, action, options, *, minute):
        gate = Barrier(len(options))
        def call(item):
            i, data = item
            with store.Store(self.path) as client:
                gate.wait(timeout=5)
                return client.submit(action,dict(event_id=f'{action}.{i}',physical_key=f'physical.{action}.{i}',minute=minute,**data))
        with ThreadPoolExecutor(max_workers=len(options)) as pool:
            return list(pool.map(call,enumerate(options)))

    def test_rollback_after_trimming_and_lost_reply_reopen(self):
        self.sc.seed()
        self.sc.act('splice.cut',physical=True,joint='original')
        self.s.run("CREATE TRIGGER fail_join BEFORE INSERT ON joints BEGIN SELECT RAISE(ABORT,'fixture fault'); END")
        payload = dict(event_id='restart-join',minute=50,physical_key='real.join',joint='new',a='left.out',b='right.in')
        with self.assertRaises(sqlite3.IntegrityError):
            self.s.submit('splice.join',payload)
        self.assertEqual(self.s.all('SELECT * FROM trims'),[])
        self.assertEqual(query.show(self.s,key='restart-join')['events'],[])
        self.assertEqual(query.show(self.s,endpoint='left.out')['ends'][0]['tail'],2)
        self.s.run('DROP TRIGGER fail_join')
        self.s.submit('splice.join',payload)  # Simulate a caller losing the committed reply.
        with store.Store(self.path) as reopened:
            original = reopened.submit('splice.join',payload)
            retransmission = reopened.submit('splice.join',dict(payload,event_id='relay-join'))
            self.assertEqual(original,retransmission)
            self.assertEqual(reopened.submit('splice.join',dict(payload,joint='other'))['reason'],'EVENT_KEY_CONFLICT')
            self.assertEqual(reopened.submit('splice.join',dict(payload,event_id='conflict',joint='other'))['reason'],'PHYSICAL_KEY_CONFLICT')
            self.assertEqual(len(reopened.all('SELECT * FROM trims')),2)
            self.assertEqual(query.show(reopened,endpoint='left.out')['ends'][0]['tail'],0)
            self.assertEqual(query.show(reopened,key='relay-join')['events'][0]['seq'],original['seq'])

    def test_rollback_partial_slots_and_cut_before_outage(self):
        self.sc.seed()
        self.sc.measure('main','baseline')
        self.sc.rules('main')
        self.sc.plan('user','main')
        self.s.run("CREATE TRIGGER fail_slot BEFORE INSERT ON slots WHEN new.port='main.rx' BEGIN SELECT RAISE(ABORT,'fixture fault'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.write('spectrum.open','open',physical='one',service='user')
        self.assertEqual(self.s.all('SELECT * FROM slots'),[])
        self.assertEqual(self.s.all('SELECT * FROM openings'),[])
        self.assertEqual(self.states()['user'],'draft')
        self.s.run('DROP TRIGGER fail_slot')
        self.write('spectrum.open','open',physical='one',service='user')
        self.assertEqual(self.write('spectrum.open','open',physical='one',service='user')['result'],'accepted')
        self.assertEqual(len(self.occupied('user')),2)
        self.s.run("CREATE TRIGGER fail_outage BEFORE INSERT ON outages BEGIN SELECT RAISE(ABORT,'fixture fault'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.write('splice.cut','cut',physical='cut1',joint='original')
        self.assertEqual(self.states()['user'],'lit')
        self.assertEqual(len(self.occupied('user')),2)
        self.assertIsNone(self.s.one('SELECT stop FROM joints')['stop'])
        self.assertEqual(query.show(self.s,key='cut')['events'],[])
        self.s.run('DROP TRIGGER fail_outage')
        cut = self.write('splice.cut','cut',physical='cut1',joint='original')
        self.assertEqual(cut['dark'],['user'])
        self.assertFalse(self.occupied('user'))

    def test_cli_input_and_exit_codes(self):
        def cli(*args):
            return subprocess.run([(sys.executable or str(Path(sys.base_prefix)/"bin"/"python3")),'-B','-m','fiber_spectrum',*map(str,args)],cwd=ROOT,
                                  text=True,capture_output=True,check=False)
        source = self.path.with_name('request.json')
        payload = self.sc.plant['cores'][0] | dict(event_id='cli',minute=0)
        source.write_text(json.dumps(payload),encoding='utf-8')
        args = ('splice','core','--db',self.path,'--input',source)
        result = cli(*args)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['result'],'accepted')
        source.write_text(json.dumps(payload | {'length':1600.0}),encoding='utf-8')
        result = cli(*args)
        self.assertEqual(result.returncode,2)
        self.assertEqual(json.loads(result.stdout)['reason'],'FLOAT_INPUT')
        self.assertEqual(cli('show','--db',self.path.with_name('absent')).returncode,3)


if __name__ == '__main__':
    unittest.main()
