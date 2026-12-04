"""Offline examples driven by the same command handlers as JSON inputs."""
import json
from pathlib import Path

from . import topology
from .query import show

NAMES = ('offset-retest', 'short-tail', 'last-port')


class Scenario:
    def __init__(self, store, *, failure=False):
        self.s = store
        self.plant = json.loads(Path(__file__).with_name('fixtures').joinpath('plant.json').read_text(encoding='utf-8'))
        self.counter = 0
        self.failure = failure
        self.log = []

    def act(self, action, *, expect=None, physical=False, minute=None, **payload):
        self.counter += 1
        key = f'{action}:{self.counter}'
        if physical:
            payload['physical_key'] = key
        receipt = self.s.submit(action, dict(event_id=key, minute=self.counter if minute is None else minute, **payload))
        if expect is None and receipt['result'] != 'accepted' or expect is not None and receipt['reason'] != expect:
            raise RuntimeError(f'{action}: {receipt}')
        self.log.append(dict(action=action, **receipt))
        return receipt

    def path(self, key):
        a,b = self.plant['paths'][key]
        return self.act('splice.path', path=key, source=a,target=b)

    def seed(self, *, short=False):
        if self.s.one('SELECT 1 FROM events LIMIT 1'):
            from .store import Reject
            raise Reject('FIXTURE_REQUIRES_EMPTY_DB')
        for core in self.plant['cores']:
            if short and core['core'] in ('left','right'):
                end = next(e for e in core['ends'] if e['site']=='bay')
                end['tail'] = 4 if core['core']=='left' else 1
            self.act('splice.core', **core)
        self.act('splice._initial_joint', **self.plant['joint'])
        self.path('main')
        self.path('aux')

    def measure(self, path, key, *, previous=None, reverse_distance=None, expect=None, forward=None, reverse=None, blind=((),())):
        row = topology.current(self.s,path)
        revision = row['id']
        snapshot = json.loads(row['data'])
        a,b = self.plant['paths'][path]
        length = snapshot['length']
        joints = [edge['distance'] for edge in snapshot['edges'] if edge['kind']=='joint']
        if forward is None:
            forward = [dict(self.plant['trace']['forward'], distance=d, id=f'f{i}') for i,d in enumerate(joints)]
        if reverse is None:
            reverse = [dict(self.plant['trace']['reverse'], distance=length-d if reverse_distance is None else reverse_distance,
                            id=f'r{i}') for i,d in enumerate(joints)]
        for i,(direction, source,target,events) in enumerate([('forward',a,b,forward),('reverse',b,a,reverse)]):
            self.act('trace.capture', physical=True, capture=f'{key}.{direction}', revision=revision,
                     source=source,target=target,length=length,direction=direction,events=events,blind=list(blind[i]))
        values = dict(round=key, revision=revision, forward=f'{key}.forward', reverse=f'{key}.reverse')
        if previous:
            values['previous'] = previous
        return self.act('trace.retest' if previous else 'trace.assess', expect=expect, **values)

    def rules(self, path, *, version=None, conflict=False, low=False, middle=False, sharing=None,
              allowed=None, exclusive=None):
        a,b = self.plant['paths'][path]
        limits = self.plant['limits'].copy() if path!='aux' else [-4200,-4000]
        if low:
            limits[0] = -4171
        devices = [dict(port=f'{path}.tx', anchor=a, role='tx', order=0),
                   dict(port=f'{path}.rx', anchor=b, role='rx', order=0,
                        loss=self.plant['terminal_loss'],limits=limits)]
        if middle:
            devices.append(dict(port=f'{path}.mid', anchor='left.out', role='rx', order=0, limits=[-4190,-4120]))
        ports = {d['port']:dict(allowed=list(allowed) if allowed else list(range(16)),exclusive=[]) for d in devices}
        if conflict:
            ports[f'{path}.rx']['exclusive'] = [[5,6]]
        if exclusive:
            ports[f'{path}.rx']['exclusive'] = exclusive
        paths = {path:devices}
        if sharing:
            shared_tx = f'{sharing}.tx'
            paths[sharing] = [dict(devices[0],port=shared_tx,anchor=self.plant['paths'][sharing][0]), devices[1]]
            ports[shared_tx] = dict(allowed=list(allowed) if allowed else list(range(16)),exclusive=[])
        self.act('spectrum.publish', version=version or path, ports=ports, paths=paths)

    def plan(self, service, path, *, replan=False, slot=5, version=None, transmit_override=None, **extra):
        return self.act('spectrum.replan' if replan else 'spectrum.plan', service=service,path=path,
                        version=version or path,slot=slot,transmit=self.plant['transmit'] if transmit_override is None else transmit_override,**extra)

    def open(self, service, *, restore=False, expect=None, **extra):
        return self.act('spectrum.restore' if restore else 'spectrum.open', service=service,
                        physical=True, expect=expect, **extra)

    def offset(self):
        self.seed()
        self.rules('main')
        self.plan('subscriber','main')
        if self.failure:
            self.measure('main','offset', reverse_distance=1591, expect='RETEST_REQUIRED')
            bad = self.open('subscriber', expect='NO_QUALIFIED_TEST')
            self.measure('main','signed',previous='offset')
            self.open('subscriber',round='signed', retry_of=bad['input_key'])
        else:
            self.measure('main','signed')
            self.open('subscriber',round='signed')

    def short_tail(self):
        self.seed(short=self.failure)
        for path in ('main','aux'):
            self.measure(path,f'{path}.before')
            self.rules(path)
            self.plan(path,path)
            self.open(path)
        self.act('splice.plan', work='repair', expected_joint='original',a='left.out',b='right.in')
        self.act('splice.cut', physical=True,joint='original',work='repair')
        bad = self.act('splice.join', physical=True,joint='rejoined',a='left.out',b='right.in',work='repair',
                       expect='SHORT_TAIL' if self.failure else None)
        path = 'main'
        if self.failure:
            self.act('splice.plan',work='repair',a='left.out',b='spare.in')
            self.act('splice.join',physical=True,joint='diverted',a='left.out',b='spare.in',work='repair',retry_of=bad['input_key'])
            path = 'alternate'
            self.path(path)
            self.rules(path)
        self.plan('main',path,replan=True,work='repair')
        stale = self.open('main',restore=True,round='main.before',expect='STALE_TEST') if self.failure else None
        self.measure(path,'repaired',previous='main.before' if not self.failure else None)
        self.open('main',restore=True,round='repaired',**({'retry_of':stale['input_key']} if stale else {}))

    def last_port(self, *, variant='slot'):
        self.seed()
        for path in ('main','aux'):
            self.measure(path,f'{path}.test')
        self.rules('aux')
        shared = 'incumbent-route' if self.failure and variant=='slot' else None
        if shared:
            self.plant['paths'][shared] = ['right.in','right.out']
            self.path(shared)
            self.measure(shared,'incumbent.test')
        self.rules('main',conflict=bool(shared),low=variant=='low',middle=variant=='middle',sharing=shared)
        self.plan('subscriber','main')
        if not self.failure:
            self.open('subscriber')
            return
        if variant=='slot':
            self.plan('incumbent',shared,slot=6,version='main', transmit_override=-4100)
            self.open('incumbent')
        bad = self.open('subscriber',expect='SLOT_CONFLICT' if variant=='slot' else 'POWER_OUT_OF_RANGE')
        self.plan('subscriber','aux',replan=True,retry_of=bad['input_key'])
        self.open('subscriber',round='aux.test',retry_of=bad['input_key'])

    def fixture(self, group):
        self.seed(short=self.failure and group=='splice')
        if group=='splice':
            self.act('splice.cut',physical=True,joint='original')
            self.act('splice.join',physical=True,joint='new',a='left.out',b='right.in',
                     expect='SHORT_TAIL' if self.failure else None)
        if group=='trace':
            self.measure('main','observed', reverse_distance=1591 if self.failure else 1592,
                         expect='RETEST_REQUIRED' if self.failure else None)
        if group=='spectrum':
            self.measure('main','baseline')
            self.rules('main', low=self.failure)
            self.plan('subscriber','main')
            self.open('subscriber',expect='POWER_OUT_OF_RANGE' if self.failure else None)
        return self.report()

    def report(self):
        return dict(receipts=self.log, state=show(self.s))
