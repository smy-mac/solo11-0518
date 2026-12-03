"""Exact power waterfall for one directed route."""
from fractions import Fraction

from .matching import PROPAGATION
from .store import fraction, rational


def calculate(snapshot, test, devices, transmit):
    losses = {c['edge']: fraction(c['loss']) for c in test['candidates']}
    stages = []
    power = Fraction(transmit)
    for distance, order, kind, identity, loss, limits in ordered_stages(snapshot, devices, losses):
        incoming = power
        power -= loss
        stage = dict(distance=distance, order=order, kind=kind, id=identity,
                     incoming=rational(incoming), loss=rational(loss), outgoing=rational(power))
        if limits is not None:
            low, high = limits
            stage.update(limits=limits, result='LOW' if power < low else 'HIGH' if power > high else 'PASS')
        stages.append(stage)
    return stages


def ordered_stages(snapshot, devices, losses):
    distances = sorted({0, snapshot['length'], *(d['distance'] for d in devices),
                        *(e['distance'] for e in snapshot['edges'])})
    previous = 0
    for distance in distances:
        if previous < distance:
            edge = next(e for e in snapshot['edges'] if e['kind']=='core' and
                        e['distance'] <= previous < e['distance']+e['length'])
            yield distance, None, 'propagation', edge['id'], Fraction(PROPAGATION*(distance-previous),1000), None
        previous = distance
        for edge in snapshot['edges']:
            if edge['kind']=='joint' and edge['distance']==distance:
                yield distance, None, 'joint', edge['id'], losses[edge['id']], None
        for device in devices:
            if device['distance']==distance:
                yield distance, device['order'], 'port', device['port'], Fraction(device['loss']), device.get('limits')
