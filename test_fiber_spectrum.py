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


class LedgerCase(unittest.TestCase):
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

    def race(self, action, options, *, minute):
        gate = Barrier(len(options))
        def call(item):
            i, data = item
            with store.Store(self.path) as client:
                gate.wait(timeout=5)
                return client.submit(action,dict(event_id=f'{action}.{i}',physical_key=f'physical.{action}.{i}',minute=minute,**data))
        with ThreadPoolExecutor(max_workers=len(options)) as pool:
            return list(pool.map(call,enumerate(options)))


class LedgerTest(LedgerCase):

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


class WorkOrderTest(LedgerCase):
    """停光作业单：领单、实接、开通、恢复与交回的离线回归。

    缆芯 U(627m) 与 W(900m)，u.far 和 w.near 在同一接续盒(站点 bay)。
    默认做法：实接事务内核对新增连通部分与当前开通，无光实接允许落账，
    作业单立即覆盖新增的送光通道；另一种做法（领单时固定隔离端点、
    范围外实接一律等交单）未实现。
    """

    U_CORE = dict(core='U', length=627,
                  ends=[dict(id='u.near', site='west', tail=2), dict(id='u.far', site='bay', tail=5)])
    W_CORE = dict(core='W', length=900,
                  ends=[dict(id='w.near', site='bay', tail=5), dict(id='w.far', site='east', tail=2)])
    V_CORE = dict(core='V', length=500,
                  ends=[dict(id='v.near', site='east', tail=2), dict(id='v.far', site='far', tail=2)])
    V2_CORE = dict(core='V2', length=400,
                   ends=[dict(id='v2.near', site='far', tail=2), dict(id='v2.far', site='remote', tail=2)])

    def plant_cores(self, *cores):
        for body in cores:
            sent = self.write('splice.core', f"core-{body['core']}", **body)
            self.assertEqual(sent['result'], 'accepted', sent)

    def measure(self, path, key):
        row = self.s.one('''SELECT r.id, r.data, p.source, p.target FROM revisions r
                            JOIN paths p ON p.id=r.path WHERE r.path=? AND r.stop IS NULL''', path)
        snapshot = json.loads(row['data'])
        length = snapshot['length']
        joints = [e for e in snapshot['edges'] if e['kind'] == 'joint']
        directions = [('forward', row['source'], row['target'],
                       [dict(id=f'f{i}', distance=e['distance'], loss=-90) for i, e in enumerate(joints)]),
                      ('reverse', row['target'], row['source'],
                       [dict(id=f'r{i}', distance=length-e['distance'], loss=230) for i, e in enumerate(joints)])]
        for direction, source, target, events in directions:
            sent = self.write('trace.capture', f'{key}.{direction}', physical=f'{key}.{direction}',
                              revision=row['id'], capture=f'{key}.{direction}', source=source, target=target,
                              length=length, direction=direction, events=events, blind=[])
            self.assertEqual(sent['result'], 'accepted', sent)
        sent = self.write('trace.assess', f'{key}.assess', round=key, revision=row['id'],
                          forward=f'{key}.forward', reverse=f'{key}.reverse')
        self.assertEqual(sent['reason'], 'SIGNED', sent)
        self.assertTrue(sent['eligible'], sent)
        return sent

    def publish(self, path, tx, rx, limits):
        ports = {port: dict(allowed=list(range(16)), exclusive=[]) for port in (f'{path}.tx', f'{path}.rx')}
        devices = [dict(port=f'{path}.tx', anchor=tx, role='tx', order=0),
                   dict(port=f'{path}.rx', anchor=rx, role='rx', order=0, loss=6, limits=limits)]
        sent = self.write('spectrum.publish', f'rules-{path}', version=path, ports=ports, paths={path: devices})
        self.assertEqual(sent['result'], 'accepted', sent)

    def plan(self, service, path, *, verb='spectrum.plan'):
        sent = self.write(verb, f'{verb}.{service}', service=service, path=path, version=path, slot=5, transmit=-4000)
        self.assertEqual(sent['result'], 'accepted', sent)
        return sent

    def active_orders(self):
        return {r['id'] for r in self.s.all('SELECT * FROM work_orders WHERE stop IS NULL')}

    def test_claim_blocked_beyond_named_path_then_granted_after_close(self):
        # U 的近端发光、远端收光，命名通路到 u.far 为止；收端就在接续盒前也不构成隔离。
        self.plant_cores(self.U_CORE, self.W_CORE)
        joined = self.write('splice.join', 'join-1', physical='join-1', joint='J1', a='u.far', b='w.near')
        self.assertEqual(joined['result'], 'accepted', joined)
        self.assertEqual(self.s.one("SELECT length FROM cores WHERE id='U'")['length'], 625)
        self.write('splice.path', 'path-u', path='u-short', source='u.near', target='u.far')
        self.measure('u-short', 'u.test')  # 按裁切后的 625m 测量、签出
        self.publish('u-short', 'u.near', 'u.far', [-4032, -4030])
        self.plan('u-service', 'u-short')
        lit = self.write('spectrum.open', 'open-u', physical='open-u', service='u-service')
        self.assertEqual(lit['result'], 'accepted', lit)
        opening = lit['opening']
        # 该次开通的路径依赖只有 U，但发端的光沿有效熔接边进入 W。
        deps = self.s.all('SELECT kind, edge FROM dependencies WHERE opening=?', opening)
        self.assertEqual({(d['kind'], d['edge']) for d in deps}, {('core', 'U')})
        blocked = self.write('splice.claim', 'claim-1', order='W-1', core='W')
        self.assertEqual(blocked['reason'], 'LIGHT_REACHES_WORK')
        self.assertEqual(blocked['openings'], [opening])  # 回执指出挡住领单的开通编号
        self.assertEqual(blocked['services'], ['u-service'])
        self.assertEqual(self.s.all('SELECT * FROM work_orders'), [])  # 不留有效作业单
        closed = self.write('spectrum.close', 'close-u', service='u-service', opening=opening)
        self.assertEqual(closed['result'], 'accepted', closed)
        granted = self.write('splice.claim', 'claim-2', order='W-1', core='W', retry_of='claim-1')
        self.assertEqual(granted['result'], 'accepted', granted)
        self.assertEqual(self.active_orders(), {'W-1'})

    def test_release_targets_only_the_named_order(self):
        self.plant_cores(self.U_CORE, self.W_CORE)
        self.write('splice.claim', 'claim-1', order='W-1', core='W')
        first = self.write('splice.release', 'release-1', order='W-1')
        self.assertEqual(first['result'], 'accepted', first)
        self.write('splice.claim', 'claim-2', order='W-2', core='W')
        again = self.write('splice.release', 'release-2', order='W-1')
        self.assertEqual(again['reason'], 'ORDER_NOT_ACTIVE')
        replay = self.write('splice.release', 'release-1', order='W-1')
        self.assertEqual(replay, first)  # 原键重传返回原回执
        self.assertEqual(self.active_orders(), {'W-2'})  # 后来领到的单不受影响
        dup = self.write('splice.claim', 'claim-3', order='W-2', core='W')
        self.assertEqual(dup['reason'], 'ORDER_EXISTS')
        unknown = self.write('splice.release', 'release-3', order='W-9')
        self.assertEqual(unknown['reason'], 'UNKNOWN_ORDER')
        bad_core = self.write('splice.claim', 'claim-4', order='W-3', core='Z')
        self.assertEqual(bad_core['reason'], 'UNKNOWN_CORE')

    def test_existing_ledger_gains_order_table_on_reopen(self):
        # 既有 SQLite 台账没有作业单表，重开后直接续用。
        self.plant_cores(self.U_CORE, self.W_CORE)
        self.s.run('DROP TABLE work_orders')
        with store.Store(self.path) as reopened:
            granted = reopened.submit('splice.claim', dict(event_id='claim-1', minute=100, order='W-1', core='W'))
            self.assertEqual(granted['result'], 'accepted', granted)
            shown = query.show(reopened, order='W-1')
            self.assertEqual([o['id'] for o in shown['orders']], ['W-1'])
            self.assertIsNone(shown['orders'][0]['stop'])
            self.assertEqual([e['key'] for e in shown['events']], ['claim-1'])

    def test_join_and_open_blocked_while_order_active(self):
        # 另一本账：U、W 起初未接，U 的短路已开通，W 已领单。
        self.plant_cores(self.U_CORE, self.W_CORE)
        self.write('splice.path', 'path-u', path='u-short', source='u.near', target='u.far')
        self.measure('u-short', 'u.test')
        self.publish('u-short', 'u.near', 'u.far', [-4032, -4030])
        self.plan('u-service', 'u-short')
        lit = self.write('spectrum.open', 'open-u', physical='open-u', service='u-service')
        opening = lit['opening']
        granted = self.write('splice.claim', 'claim-1', order='W-1', core='W')
        self.assertEqual(granted['result'], 'accepted', granted)
        # 报送同一对端点的实接：它不创建新开通，只在领单和开通时检查就会放过它。
        blocked = self.write('splice.join', 'join-1', physical='join-1', joint='J1', a='u.far', b='w.near')
        self.assertEqual(blocked['reason'], 'LIGHT_REACHES_WORK')
        self.assertEqual(blocked['orders'], ['W-1'])
        self.assertEqual(blocked['openings'], [opening])
        # 两端余长、芯长、熔接边和修订均未改变；原业务仍由同一开通承载；作业单仍有效。
        self.assertEqual(self.s.all('SELECT * FROM joints'), [])
        self.assertEqual(self.s.all('SELECT * FROM trims'), [])
        self.assertEqual(self.s.one("SELECT tail FROM ends WHERE id='u.far'")['tail'], 5)
        self.assertEqual(self.s.one("SELECT tail FROM ends WHERE id='w.near'")['tail'], 5)
        self.assertEqual(self.s.one("SELECT length FROM cores WHERE id='U'")['length'], 627)
        self.assertEqual(self.s.one("SELECT length FROM cores WHERE id='W'")['length'], 900)
        self.assertEqual(len(self.s.all('SELECT * FROM revisions')), 1)
        self.assertEqual(len(self.s.all('SELECT * FROM topology_events')), 2)
        self.assertEqual(self.states(), {'u-service': 'lit'})
        self.assertIsNone(self.s.one('SELECT stop FROM openings WHERE id=?', opening)['stop'])
        self.assertEqual(self.active_orders(), {'W-1'})
        # 开通方向：待开业务已具备签出、频谱和收光条件，但发端能到达作业芯。
        self.write('splice.path', 'path-w', path='w-short', source='w.near', target='w.far')
        self.measure('w-short', 'w.test')
        self.publish('w-short', 'w.near', 'w.far', [-4043, -4041])
        self.plan('w-service', 'w-short')
        blocked_open = self.write('spectrum.open', 'open-w', physical='open-w', service='w-service')
        self.assertEqual(blocked_open['reason'], 'LIGHT_REACHES_WORK')
        self.assertEqual(blocked_open['orders'], ['W-1'])  # 回执返回作业单编号
        self.assertEqual(self.states()['w-service'], 'draft')  # 业务仍待开通
        self.assertEqual(self.occupied('w-service'), [])  # 没有新增占槽
        self.assertEqual(self.s.all('SELECT * FROM openings WHERE service=?', 'w-service'), [])
        # 与作业范围无关的送光照常办理。
        self.plant_cores(self.V_CORE)
        self.write('splice.path', 'path-v', path='v-short', source='v.near', target='v.far')
        self.measure('v-short', 'v.test')
        self.publish('v-short', 'v.near', 'v.far', [-4027, -4025])
        self.plan('v-service', 'v-short')
        ok = self.write('spectrum.open', 'open-v', physical='open-v', service='v-service')
        self.assertEqual(ok['result'], 'accepted', ok)
        # 交回后，此前仅因停光作业被挡住的开通正常成立。
        self.write('splice.release', 'release-1', order='W-1')
        opened = self.write('spectrum.open', 'open-w-2', physical='open-w-2', service='w-service', retry_of='open-w')
        self.assertEqual(opened['result'], 'accepted', opened)
        self.assertEqual(self.states()['w-service'], 'lit')

    def test_dark_join_extends_coverage_and_open_waits_for_release(self):
        # 停用 U 后，两个暂时无光的端点实接：允许落账，作业单立即覆盖新增通道。
        self.plant_cores(self.U_CORE, self.W_CORE)
        self.write('splice.path', 'path-u', path='u-short', source='u.near', target='u.far')
        self.measure('u-short', 'u.test')
        self.publish('u-short', 'u.near', 'u.far', [-4032, -4030])
        self.plan('u-service', 'u-short')
        lit = self.write('spectrum.open', 'open-u', physical='open-u', service='u-service')
        self.write('spectrum.close', 'close-u', service='u-service', opening=lit['opening'])
        granted = self.write('splice.claim', 'claim-1', order='W-1', core='W')
        self.assertEqual(granted['result'], 'accepted', granted)
        joined = self.write('splice.join', 'join-1', physical='join-1', joint='J1', a='u.far', b='w.near')
        self.assertEqual(joined['result'], 'accepted', joined)
        self.assertEqual(self.s.one("SELECT length FROM cores WHERE id='U'")['length'], 625)
        # U 上的普通业务即使按实接后的长度重新测量和签出，也得等交单才能点亮。
        self.measure('u-short', 'u.retest')
        self.plan('u-next', 'u-short')
        blocked = self.write('spectrum.open', 'open-u2', physical='open-u2', service='u-next')
        self.assertEqual(blocked['reason'], 'LIGHT_REACHES_WORK')
        self.assertEqual(blocked['orders'], ['W-1'])
        self.assertEqual(self.states()['u-next'], 'draft')
        self.assertEqual(self.occupied('u-next'), [])
        # 与作业范围无关的实接和送光照常办理。
        self.plant_cores(self.V_CORE, self.V2_CORE)
        other = self.write('splice.join', 'join-2', physical='join-2', joint='J2', a='v.far', b='v2.near')
        self.assertEqual(other['result'], 'accepted', other)
        self.write('splice.path', 'path-v', path='v-short', source='v.near', target='v.far')
        self.measure('v-short', 'v.test')
        self.publish('v-short', 'v.near', 'v.far', [-4027, -4025])
        self.plan('v-service', 'v-short')
        ok = self.write('spectrum.open', 'open-v', physical='open-v', service='v-service')
        self.assertEqual(ok['result'], 'accepted', ok)
        # 交单后，被挡的普通开通成立。
        self.write('splice.release', 'release-1', order='W-1')
        opened = self.write('spectrum.open', 'open-u2r', physical='open-u2r', service='u-next', retry_of='open-u2')
        self.assertEqual(opened['result'], 'accepted', opened)
        self.assertEqual(self.states()['u-next'], 'lit')

    def test_restore_faces_the_same_check(self):
        # 割接失光后的续办恢复走同一道检查。
        self.plant_cores(self.U_CORE, self.W_CORE)
        self.write('splice.join', 'join-1', physical='join-1', joint='J1', a='u.far', b='w.near')
        self.write('splice.path', 'path-uw', path='u-w', source='u.near', target='w.far')
        self.measure('u-w', 'uw.test')
        self.publish('u-w', 'u.near', 'w.far', [-4138, -4136])
        self.plan('x-service', 'u-w')
        lit = self.write('spectrum.open', 'open-x', physical='open-x', service='x-service')
        self.assertEqual(lit['result'], 'accepted', lit)
        cut = self.write('splice.cut', 'cut-1', physical='cut-1', joint='J1')
        self.assertEqual(cut['dark'], ['x-service'])
        self.assertEqual(self.states()['x-service'], 'dark')
        granted = self.write('splice.claim', 'claim-1', order='W-1', core='W')
        self.assertEqual(granted['result'], 'accepted', granted)
        rejoined = self.write('splice.join', 'join-2', physical='join-2', joint='J2', a='u.far', b='w.near')
        self.assertEqual(rejoined['result'], 'accepted', rejoined)
        self.plan('x-service', 'u-w', verb='spectrum.replan')
        self.measure('u-w', 'uw.retest')
        blocked = self.write('spectrum.restore', 'restore-x', physical='restore-x', service='x-service')
        self.assertEqual(blocked['reason'], 'LIGHT_REACHES_WORK')
        self.assertEqual(blocked['orders'], ['W-1'])
        self.assertEqual(self.states()['x-service'], 'dark')
        self.assertEqual(self.occupied('x-service'), [])
        self.write('splice.release', 'release-1', order='W-1')
        restored = self.write('spectrum.restore', 'restore-x-2', physical='restore-x-2',
                              service='x-service', retry_of='restore-x')
        self.assertEqual(restored['result'], 'accepted', restored)
        self.assertEqual(self.states()['x-service'], 'lit')

    def test_broken_core_both_halves_protected(self):
        # W 实断后，作业范围仍覆盖两端各自所连的半芯，按实际端点和有效边判断。
        self.plant_cores(self.W_CORE, self.V_CORE)
        self.write('splice.join', 'join-1', physical='join-1', joint='J1', a='w.far', b='v.near')
        self.write('splice.break', 'break-1', physical='break-1', core='W', distance=400)
        self.write('splice.path', 'path-v', path='v-short', source='v.near', target='v.far')
        self.measure('v-short', 'v.test')
        self.publish('v-short', 'v.near', 'v.far', [-4027, -4025])
        self.plan('v-service', 'v-short')
        lit = self.write('spectrum.open', 'open-v', physical='open-v', service='v-service')
        self.assertEqual(lit['result'], 'accepted', lit)
        blocked = self.write('splice.claim', 'claim-1', order='W-1', core='W')
        self.assertEqual(blocked['reason'], 'LIGHT_REACHES_WORK')
        # 光到得了 w.far 所连的半芯，穿不过断点到不了 w.near。
        self.assertEqual(blocked['endpoints'], ['w.far'])
        self.assertEqual(blocked['openings'], [lit['opening']])
        self.write('spectrum.close', 'close-v', service='v-service', opening=lit['opening'])
        granted = self.write('splice.claim', 'claim-2', order='W-1', core='W', retry_of='claim-1')
        self.assertEqual(granted['result'], 'accepted', granted)

    def test_concurrent_open_and_claim_commit_exactly_one(self):
        self.plant_cores(self.U_CORE, self.W_CORE)
        self.write('splice.join', 'join-1', physical='join-1', joint='J1', a='u.far', b='w.near')
        self.write('splice.path', 'path-u', path='u-short', source='u.near', target='u.far')
        self.measure('u-short', 'u.test')
        self.publish('u-short', 'u.near', 'u.far', [-4032, -4030])
        self.plan('u-service', 'u-short')
        gate = Barrier(2)

        def call(item):
            i, (action, data) = item
            with store.Store(self.path) as client:
                gate.wait(timeout=5)
                return client.submit(action, dict(event_id=f'race.{i}', physical_key=f'race.{i}', minute=100, **data))

        submissions = [('spectrum.open', dict(service='u-service')),
                       ('splice.claim', dict(order='W-1', core='W'))]
        with ThreadPoolExecutor(max_workers=2) as pool:
            opened, claimed = list(pool.map(call, enumerate(submissions)))
        # 先写进账的成立，另一笔按已提交的状态拒绝。
        self.assertEqual(sorted(r['result'] for r in (opened, claimed)), ['accepted', 'rejected'])
        if opened['result'] == 'accepted':
            self.assertEqual(claimed['reason'], 'LIGHT_REACHES_WORK')
            self.assertEqual(claimed['openings'], [opened['opening']])
        else:
            self.assertEqual(opened['reason'], 'LIGHT_REACHES_WORK')
            self.assertEqual(opened['orders'], ['W-1'])
        with store.Store(self.path) as reopened:
            # 重开后不能同时看到有效作业单和可达它的活动发端。
            self.assertEqual(topology.light_conflicts(reopened), [])
            snap = query.show(reopened)
            active = [o for o in snap['work_orders'] if o['stop'] is None]
            lit = [o for o in snap['openings'] if o['stop'] is None]
            self.assertEqual(len(active) + len(lit), 1)
            if claimed['result'] == 'accepted':
                self.assertEqual(len(active), 1)
                self.assertEqual(snap['slots'], [])
                # 按原单编号交回后，此前仅因停光作业被挡住的开通正常成立。
                back = reopened.submit('splice.release', dict(event_id='release-1', minute=100, order='W-1'))
                self.assertEqual(back['result'], 'accepted', back)
                retry = reopened.submit('spectrum.open', dict(event_id='open-retry', physical_key='open-retry',
                                                              minute=100, service='u-service', retry_of='race.0'))
                self.assertEqual(retry['result'], 'accepted', retry)
                self.assertEqual(len(reopened.all('SELECT * FROM slots WHERE stop IS NULL')), 2)
                self.assertEqual(topology.light_conflicts(reopened), [])
            else:
                self.assertEqual(len(lit), 1)
                self.assertEqual(len([r for r in snap['slots'] if r['stop'] is None]), 2)


if __name__ == '__main__':
    unittest.main()
