from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from fiber_spectrum import gates, lifecycle, matching, power, query, slots, store, topology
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


class ParallelLedgerTest(unittest.TestCase):
    """Interleavings driven by controllable prepare-phase pause points.

    Bidirectional pairing and along-route power accounting finish before the
    SQLite write lock is taken.  Every assertion below therefore hinges on the
    order of commits and queries on a real on-disk ledger, never on the
    order in which calculations happened.
    """

    def setUp(self):
        tmp = TemporaryDirectory(prefix='fiber-parallel-')
        self.addCleanup(tmp.cleanup)
        self.addCleanup(gates.clear)
        self.path = Path(tmp.name)/'ledger.sqlite'
        self.s = store.Store(self.path, initialize=True)
        self.addCleanup(self.s.db.close)
        self.sc = Scenario(self.s)
        self.pool = ThreadPoolExecutor(max_workers=2)
        self.addCleanup(self.pool.shutdown)

    def client(self):
        # The connection is created and closed inside the calling thread: SQLite
        # connections are thread-affine and must not be shared across threads.
        db = store.Store(self.path)
        self.addCleanup(db.db.close)
        return db

    def start_submit(self, action, payload):
        def call():
            db = store.Store(self.path)
            try:
                return db.submit(action, payload)
            finally:
                db.db.close()
        return self.pool.submit(call)

    @staticmethod
    def wait_arrived(pause):
        if not pause.arrived.wait(timeout=5):
            raise AssertionError('worker never reached the pause point')

    @contextmanager
    def paused(self, kind, key):
        # Guarantees the parked worker is released even if an assertion fails
        # mid-interleaving, so test cleanup never blocks on a stuck gate.
        pause = gates.install(kind, key)
        try:
            yield pause
        finally:
            gates.release(kind, key)

    def physical(self, action, key, minute, **data):
        return dict(event_id=key, minute=minute, physical_key=key, **data)

    def capture_pair(self, prefix, revision, minute, *, forward_loss, reverse_loss,
                     source='left.in', target='right.out', length=2400, joint_distance=800):
        fw = self.physical('trace.capture', f'{prefix}.forward', minute, capture=f'{prefix}.forward',
                           revision=revision, source=source, target=target, length=length,
                           direction='forward', events=[dict(id=f'{prefix}.f', distance=joint_distance,
                                                              loss=forward_loss)], blind=[])
        rv = self.physical('trace.capture', f'{prefix}.reverse', minute, capture=f'{prefix}.reverse',
                           revision=revision, source=target, target=source, length=length,
                           direction='reverse', events=[dict(id=f'{prefix}.r', distance=length-joint_distance,
                                                              loss=reverse_loss)], blind=[])
        self.s.submit('trace.capture', fw)
        self.s.submit('trace.capture', rv)

    def active_rounds(self, revision):
        return self.s.all('SELECT id FROM rounds WHERE revision=? AND start IS NOT NULL AND stop IS NULL', revision)

    def test_pairing_paused_lets_independent_open_commit_and_survive(self):
        self.sc.seed()
        rev = self.sc.measure('main', 'main')['revision']
        self.sc.measure('aux', 'aux')
        self.sc.rules('main')
        self.sc.rules('aux')
        self.sc.plan('main-svc', 'main')
        self.sc.plan('aux-svc', 'aux')
        # Two fresh captures for a complete retest that would sign out on its own.
        self.capture_pair('again', rev, 90, forward_loss=-90, reverse_loss=230)
        with self.paused('pairing', 'retest-round') as pause:
            worker = self.start_submit('trace.retest', dict(event_id='retest', minute=90, round='retest-round',
                                                            revision=rev, previous='main',
                                                            forward='again.forward', reverse='again.reverse'))
            self.wait_arrived(pause)
            # Same ledger, separate connection, disjoint cores and ports, qualified round.
            other = self.client()
            opened = other.submit('spectrum.open', self.physical('spectrum.open', 'aux-open', 90, service='aux-svc'))
            self.assertEqual(opened['result'], 'accepted', opened)
            view = query.show(other, service='aux-svc')
            self.assertEqual(view['services'][0]['state'], 'lit')
            self.assertTrue(view['openings'] and view['slots'])
        retest = worker.result(timeout=5)
        self.assertEqual(retest['result'], 'accepted')
        self.assertTrue(retest['eligible'])
        # The independent opening and its slots remain, and the retest signed out.
        self.assertEqual(query.show(self.s, service='aux-svc')['services'][0]['state'], 'lit')
        self.assertTrue(self.s.all('SELECT 1 FROM slots WHERE stop IS NULL'))
        self.assertEqual([r['id'] for r in self.active_rounds(rev)], ['retest-round'])
        self.assertEqual(self.s.one('SELECT stop FROM rounds WHERE id=?', 'main')['stop'], retest['seq'])

    def test_power_paused_slot_conflict_rejects_without_any_port_occupation(self):
        self.sc.seed()
        self.sc.plant['paths']['local'] = ['right.in', 'right.out']
        self.sc.path('local')
        self.sc.measure('main', 'main')
        self.sc.measure('local', 'local')
        self.sc.rules('main', sharing='local')
        self.sc.plan('first', 'main')
        self.sc.plan('second', 'local', version='main', transmit_override=-4100)
        with self.paused('power', 'first') as pause:
            first = self.start_submit('spectrum.open', self.physical('spectrum.open', 'first-open', 90, service='first'))
            self.wait_arrived(pause)
            # The named local route opens first and captures the shared receiver slot.
            other = self.client()
            winner = other.submit('spectrum.open', self.physical('spectrum.open', 'second-open', 90, service='second'))
            self.assertEqual(winner['result'], 'accepted', winner)
        refusal = first.result(timeout=5)
        self.assertEqual(refusal['reason'], 'SLOT_CONFLICT')
        self.assertEqual(refusal['port'], 'main.rx')
        self.assertEqual(self.states_of(other), dict(first='draft', second='lit'))
        # The loser leaves no opening, no slots and no dependencies behind.
        self.assertEqual(self.s.all('SELECT * FROM openings WHERE service=?', 'first'), [])
        self.assertEqual(self.s.all('SELECT * FROM slots s JOIN openings o ON o.id=s.opening WHERE o.service=?',
                                    'first'), [])
        self.assertEqual(self.s.all('SELECT * FROM dependencies d JOIN openings o ON o.id=d.opening WHERE o.service=?',
                                    'first'), [])
        self.assertEqual([r['port'] for r in query.show(self.s, service='second')['slots']],
                         ['local.tx', 'main.rx'])

    def test_cut_during_paused_pairing_archives_revision_and_retest_goes_stale(self):
        self.sc.seed()
        rev = self.sc.measure('main', 'r0')['revision']
        self.sc.rules('main')
        self.sc.plan('incumbent', 'main')
        self.sc.open('incumbent')
        self.capture_pair('redo', rev, 90, forward_loss=-90, reverse_loss=230)
        with self.paused('pairing', 'redo-round') as pause:
            worker = self.start_submit('trace.retest', dict(event_id='redo', minute=90, round='redo-round',
                                                            revision=rev, previous='r0',
                                                            forward='redo.forward', reverse='redo.reverse'))
            self.wait_arrived(pause)
            other = self.client()
            cut = other.submit('splice.cut', self.physical('splice.cut', 'cut-90', 90, joint='original'))
            self.assertEqual(cut['result'], 'accepted', cut)
            # Before the pairing resumes the outage, released slots and sealed R0 are visible.
            self.assertEqual(query.show(other, service='incumbent')['services'][0]['state'], 'dark')
            self.assertEqual(other.all('SELECT * FROM slots WHERE stop IS NULL'), [])
            self.assertIsNotNone(other.one('SELECT stop FROM revisions WHERE id=?', rev)['stop'])
            self.assertIsNotNone(other.one('SELECT stop FROM rounds WHERE id=?', 'r0')['stop'])
        retest = worker.result(timeout=5)
        self.assertEqual(retest['reason'], 'STALE_REVISION')
        # No round is signed out against the old revision; the cut's effects stay intact.
        self.assertEqual(self.active_rounds(rev), [])
        self.assertEqual(query.show(self.s, service='incumbent')['services'][0]['state'], 'dark')
        outage = query.show(self.s, service='incumbent')['outages'][0]
        self.assertIsNone(outage['stop'])
        self.assertEqual(self.s.one('SELECT stop FROM joints WHERE id=?', 'original')['stop'], cut['seq'])
        # Ordinary historical assessment of archived revision R0 still works via the same entry.
        historical = self.s.submit('trace.assess', dict(event_id='history', minute=91, round='archive-r0',
                                                        revision=rev, forward='r0.forward', reverse='r0.reverse'))
        self.assertEqual(historical['reason'], 'SIGNED')
        self.assertTrue(historical['qualified'])
        self.assertFalse(historical['eligible'])

    def test_default_ordering_open_ready_first_is_decided_by_commit_not_calculation(self):
        # Default policy: submissions decide openings in commit order.  A ready
        # opening that commits while a retest is still pairing is carried by the
        # then-effective R0; the later R1 sign-out cannot change that basis.
        self.sc.seed()
        rev = self.sc.measure('main', 'r0')['revision']
        self.sc.rules('main', low_limit=-4173)
        self.sc.plan('served', 'main')
        self.capture_pair('r1', rev, 90, forward_loss=-92, reverse_loss=240)
        with self.paused('pairing', 'r1-round') as pause:
            retest_job = self.start_submit('trace.retest', dict(event_id='r1-event', minute=90, round='r1-round',
                                                                revision=rev, previous='r0',
                                                                forward='r1.forward', reverse='r1.reverse'))
            self.wait_arrived(pause)
            other = self.client()
            opened = other.submit('spectrum.open', self.physical('spectrum.open', 'open-r0', 90, service='served'))
            self.assertEqual(opened['result'], 'accepted', opened)
            self.assertEqual(opened['revision'], rev)
        retest = retest_job.result(timeout=5)
        self.assertTrue(retest['eligible'])
        view = query.show(other, service='served')
        opening_id = view['openings'][0]['id']
        self.assertEqual(view['openings'][0]['round'], 'r0')
        audit = query.show(other, opening=opening_id)
        joint_stage = next(stage for stage in audit['stages'] if stage['kind'] == 'joint')
        self.assertEqual(store.fraction(joint_stage['loss']), 70)
        receiver = audit['stages'][-1]
        self.assertEqual(store.fraction(receiver['outgoing']), -4172)
        self.assertEqual(receiver['result'], 'PASS')

    def test_round_signed_before_opening_commits_redecides_power_on_new_round(self):
        # Same interleaving the other way: when R1 is already booked before the
        # opening commits, the R0-based waterfall computed during preparation is
        # discarded and the receipt is decided by R1.
        self.sc.seed()
        rev = self.sc.measure('main', 'r0')['revision']
        self.sc.rules('main', low_limit=-4173)
        self.sc.plan('served', 'main')
        self.capture_pair('r1', rev, 90, forward_loss=-92, reverse_loss=240)
        with self.paused('power', 'served') as pause:
            open_job = self.start_submit('spectrum.open', self.physical('spectrum.open', 'open-late', 90,
                                                                        service='served'))
            self.wait_arrived(pause)
            other = self.client()
            r1 = other.submit('trace.retest', dict(event_id='r1-event', minute=90, round='r1-round', revision=rev,
                                                   previous='r0', forward='r1.forward', reverse='r1.reverse'))
            self.assertTrue(r1['eligible'])
        refusal = open_job.result(timeout=5)
        self.assertEqual(refusal['reason'], 'POWER_OUT_OF_RANGE')
        self.assertEqual(store.fraction(refusal['receivers'][0]['outgoing']), -4176)
        self.assertEqual(query.show(other, service='served')['services'][0]['state'], 'draft')
        self.assertFalse(self.s.all('SELECT 1 FROM slots WHERE stop IS NULL'))
        # Explicitly asking for the archived R0 keeps the old-round rule.
        explicit = self.s.submit('spectrum.open', self.physical('spectrum.open', 'open-r0-explicit', 91,
                                                                service='served', round='r0'))
        self.assertEqual(explicit['reason'], 'STALE_TEST')

    def test_legacy_ledger_reopens_and_retransmission_keeps_original_receipt(self):
        self.sc.seed()
        self.sc.measure('main', 'main')
        self.sc.rules('main')
        self.sc.plan('user', 'main')
        payload = self.physical('spectrum.open', 'legacy-open', 50, service='user')
        first = self.s.submit('spectrum.open', payload)
        self.assertEqual(first['result'], 'accepted')
        # An existing on-disk ledger is reopened through a brand new connection.
        with store.Store(self.path) as reopened:
            duplicate = reopened.submit('spectrum.open', dict(payload))
            self.assertEqual(duplicate, first)
            self.assertEqual(duplicate['opening'], first['opening'])
            view = query.show(reopened, service='user')
            self.assertEqual(view['services'][0]['state'], 'lit')
            self.assertEqual(len(view['slots']), 2)
        # Basis, slots and receipt are one atomic fact: no partial opening exists.
        self.assertEqual(len(self.s.all('SELECT * FROM openings WHERE stop IS NULL')), 1)
        self.assertEqual(len(self.s.all('SELECT * FROM slots WHERE stop IS NULL')), 2)

    def test_held_signout_order_waits_but_cut_and_independent_path_still_commit(self):
        # Explicit waiting policy: hold this path's sign-out order by parking the
        # opening's preparation before it takes the lock, then drive R1 to book
        # first.  The wait may only delay this path's new opening -- a cut and an
        # independent path keep committing -- and when the opening finally runs
        # it is decided by R1, never by the R0 waterfall computed earlier.
        self.sc.seed()
        rev = self.sc.measure('main', 'r0')['revision']
        self.sc.measure('aux', 'aux')
        self.sc.rules('main', low_limit=-4173)
        self.sc.rules('aux')
        self.sc.plan('served', 'main')
        self.sc.plan('aux-svc', 'aux')
        self.capture_pair('r1', rev, 90, forward_loss=-92, reverse_loss=240)
        with self.paused('power', 'served') as pause:
            open_job = self.start_submit('spectrum.open', self.physical('spectrum.open', 'open-wait', 90,
                                                                        service='served'))
            self.wait_arrived(pause)
            other = self.client()
            # An independent path with disjoint cores and ports opens straight away.
            independent = other.submit('spectrum.open', self.physical('spectrum.open', 'aux-open', 90,
                                                                      service='aux-svc'))
            self.assertEqual(independent['result'], 'accepted', independent)
            # A real cut on a disjoint joint still commits while the opening waits.
            self.s.submit('splice.join', self.physical('splice.join', 'extra-join', 90,
                                                       joint='side', a='aux.out', b='spare.out'))
            joined = other.submit('splice.cut', self.physical('splice.cut', 'side-cut', 90, joint='side'))
            self.assertEqual(joined['result'], 'accepted', joined)
            # R1 signs out while the main-path opening is still holding its order.
            r1 = other.submit('trace.retest', dict(event_id='r1-event', minute=90, round='r1-round', revision=rev,
                                                   previous='r0', forward='r1.forward', reverse='r1.reverse'))
            self.assertTrue(r1['eligible'])
        refusal = open_job.result(timeout=5)
        self.assertEqual(refusal['reason'], 'POWER_OUT_OF_RANGE')
        self.assertEqual(store.fraction(refusal['receivers'][0]['outgoing']), -4176)
        self.assertEqual(query.show(other, service='served')['services'][0]['state'], 'draft')
        # The independent opening survived; the main service holds no slots.
        self.assertEqual(query.show(other, service='aux-svc')['services'][0]['state'], 'lit')
        self.assertEqual({r['service'] for r in other.all(
            'SELECT o.service FROM slots s JOIN openings o ON o.id=s.opening WHERE s.stop IS NULL')}, {'aux-svc'})
        # Once the blocker clears the service stays draft; an explicit R0 request keeps the old-round rule.
        explicit = self.s.submit('spectrum.open', self.physical('spectrum.open', 'r0-only', 91,
                                                                service='served', round='r0'))
        self.assertEqual(explicit['reason'], 'STALE_TEST')

    def test_without_pauses_heavy_work_commits_through_the_normal_entry(self):
        # With no pause installed the checkpoint is a no-op and both heavy
        # actions behave exactly as the direct handlers, via Store.submit.
        self.sc.seed()
        rev = self.sc.measure('main', 'plain')['revision']
        self.sc.rules('main')
        self.sc.plan('user', 'main')
        opened = self.s.submit('spectrum.open', self.physical('spectrum.open', 'plain-open', 60, service='user'))
        self.assertEqual(opened['result'], 'accepted')
        self.assertEqual(store.fraction(opened['receivers'][0]['outgoing']), -4172)
        self.capture_pair('again', rev, 61, forward_loss=-90, reverse_loss=230)
        retest = self.s.submit('trace.retest', dict(event_id='plain-retest', minute=61, round='plain-r1',
                                                    revision=rev, previous='plain',
                                                    forward='again.forward', reverse='again.reverse'))
        self.assertTrue(retest['eligible'])

    def states_of(self, connection):
        return {r['id']: r['state'] for r in connection.all('SELECT * FROM services')}


if __name__ == '__main__':
    unittest.main()
