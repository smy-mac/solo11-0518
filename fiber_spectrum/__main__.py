"""从本地 JSON 记账并输出 JSON 回执。"""
import argparse
import json
from pathlib import Path
import sqlite3
import tempfile

from . import lifecycle, matching, slots, topology
from .query import rules, show
from .scenarios import NAMES, Scenario
from .store import Reject, Store

GROUPS = {'splice': topology.HANDLERS, 'trace': matching.HANDLERS,
          'spectrum': {**slots.HANDLERS, **lifecycle.HANDLERS}}


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest='command', required=True)
    for command in ('init','rules','show'):
        p = commands.add_parser(command)
        p.add_argument('--db',required=True)
        if command=='show':
            selection = p.add_mutually_exclusive_group()
            for key in ('endpoint','revision','path','round','service','key','work','opening','order'):
                selection.add_argument('--'+key, type=int if key in ('revision','opening') else str,
                                       dest='round_id' if key=='round' else key)
            p.add_argument('--before',type=int)
    for group, handlers in GROUPS.items():
        p = commands.add_parser(group)
        p.add_argument('--db', dest='group_db')
        p.add_argument('--fixture',choices=('normal','failure'))
        verbs = p.add_subparsers(dest='verb')
        for verb in handlers:
            if not verb.startswith('_'):
                cmd = verbs.add_parser(verb)
                cmd.add_argument('--db')
                cmd.add_argument('--input',required=True)
    p = commands.add_parser('demo')
    p.add_argument('--scenario',choices=NAMES,required=True)
    return root


def demos(name):
    output = {}
    for variant in ('normal','failure',*(['low','middle'] if name=='last-port' else [])):
        with tempfile.TemporaryDirectory(prefix='fiber-demo-') as tmp:
            with Store(Path(tmp)/'demo.sqlite',initialize=True) as s:
                scenario = Scenario(s,failure=variant!='normal')
                if name=='offset-retest':
                    scenario.offset()
                elif name=='short-tail':
                    scenario.short_tail()
                else:
                    scenario.last_port(variant='slot' if variant in ('normal','failure') else variant)
                output[variant] = scenario.report()
    return output


def fixture(group, variant, db):
    if db is None:
        with tempfile.TemporaryDirectory(prefix='fiber-fixture-') as tmp:
            return fixture(group,variant,Path(tmp)/'fixture.sqlite')
    with Store(db,initialize=True) as s:
        return Scenario(s,failure=variant=='failure').fixture(group)


def parse_document(path):
    def reject_duplicates(pairs):
        obj = dict(pairs)
        if len(obj)!=len(pairs):
            raise Reject('DUPLICATE_JSON_KEY')
        return obj

    return json.loads(Path(path).read_text(encoding='utf-8'),object_pairs_hook=reject_duplicates)


def execute(args):
    command = args.command
    if command=='demo':
        return demos(args.scenario)
    if command in GROUPS:
        if args.fixture:
            if args.verb:
                raise Reject('FIXTURE_WITH_WRITE_COMMAND')
            return fixture(command,args.fixture,args.group_db)
        if not args.verb or not (args.db or args.group_db):
            raise Reject('WRITE_REQUIRES_DB_AND_INPUT')
        payload = parse_document(args.input)
        with Store(args.db or args.group_db) as s:
            return s.submit(command+'.'+args.verb,payload)
    with Store(args.db,initialize=command=='init') as s:
        if command=='init':
            return dict(result='accepted',reason='INITIALIZED')
        if command=='rules':
            return rules(s)
        return show(s,**{k:v for k,v in vars(args).items() if k not in ('command','db')})


def main():
    try:
        data = execute(parser().parse_args())
        code = 2 if data.get('result')=='rejected' else 0
    except (Reject,OSError,ValueError) as exc:
        data = dict(result='rejected',reason=exc.reason if isinstance(exc,Reject) else 'INVALID_INPUT',detail=str(exc))
        code = 2
    except sqlite3.Error as exc:
        data = dict(result='error',reason='STORAGE_ERROR',detail=str(exc))
        code = 3
    print(json.dumps(data, ensure_ascii=False,allow_nan=False))
    return code


if __name__=='__main__':
    raise SystemExit(main())
