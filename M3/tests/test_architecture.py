"""The architecture diagram matches the code: checked, not hoped.

    python -m tests.test_architecture            needs nothing but the repository

The picture is drawn by python -m kestrel_m3.architecture (mermaid-cli).

It reads the Mermaid block of docs/architecture.md, docker-compose.yml and the DAG file (as source,
so Airflow is not needed) and checks:
1. every Compose service is a box of the diagram, and every box inside the stack is a Compose service
2. every DAG task is a box inside the scheduler, in the DAG's order, and nothing else is in there
3. the stream_analytics group holds exactly the group's tasks
4. the dashboard and the MCP server read the warehouse as kestrel_reader
5. the picture exists and was drawn from this diagram
"""
import ast
import hashlib
import re
from pathlib import Path

import yaml

from kestrel_m3.architecture import PNG, STAMP, diagram

M3 = Path(__file__).resolve().parents[1]
NODE = re.compile(r'^\s*([A-Za-z][\w-]*)\s*(?:\[|\(|\{)')


def parse(mermaid):
    """Node ids, the subgraph each is declared in (innermost and all), and the edges."""
    nodes, stack, groups = {}, [], {}
    for line in mermaid.splitlines():
        s = line.strip()
        if s.startswith('subgraph '):
            name = re.match(r'subgraph\s+([\w-]+)', s).group(1)
            groups[name] = list(stack)
            stack.append(name)
        elif s == 'end':
            stack.pop()
        elif (m := NODE.match(line)) and not s.startswith(('direction', 'flowchart')):
            nodes.setdefault(m.group(1), list(stack))
    edges = set()
    for line in mermaid.splitlines():
        if '-->' in line or '-.->' in line:
            parts = re.split(r'\s*(?:<-->|-->|-\.->)(?:\|[^|]*\|)?\s*', line.strip())
            names = [re.match(r'([A-Za-z][\w-]*)', p).group(1) for p in parts if re.match(r'[A-Za-z]', p)]
            edges.update(zip(names, names[1:]))
    return nodes, groups, edges


def compose_services():
    compose = yaml.safe_load((M3 / 'docker-compose.yml').read_text(encoding='utf-8'))
    return list(compose['services'])


def dag_tasks():
    """Task ids in source order, with their group, read from the DAG file without importing Airflow."""
    source = (M3 / 'airflow' / 'dags' / 'kestrel_pipeline.py').read_text(encoding='utf-8')
    tree = ast.parse(source)
    group_ranges = []
    for node in ast.walk(tree):
        if isinstance(node, ast.With):
            for item in node.items:
                call = item.context_expr
                if isinstance(call, ast.Call) and getattr(call.func, 'id', '') == 'TaskGroup':
                    group_ranges.append((call.args[0].value, node.lineno, node.end_lineno))
    tasks = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, 'id', '') == 'stage':
            group = next((g for g, a, b in group_ranges if a <= node.lineno <= b), None)
            tasks.append((node.lineno, node.col_offset, node.args[0].value, group))
    return [(task, group) for _, _, task, group in sorted(tasks)], [g for g, _, _ in group_ranges]


def main():
    mermaid = diagram()
    nodes, groups, edges = parse(mermaid)

    services = compose_services()
    missing = [s for s in services if s not in nodes and s not in groups]
    assert not missing, f'Compose services missing from the diagram: {missing}'
    in_stack = [n for n, where in nodes.items() if where == ['stack']]
    extra = [n for n in in_stack if n not in services and n != 'files']
    assert not extra, f'boxes in the stack that are not Compose services: {extra}'
    assert groups.get('airflow-scheduler') == ['stack'], 'the DAG is drawn inside the airflow-scheduler box'
    print(f'1. all {len(services)} Compose services are in the diagram, and nothing else is in the stack: '
          + ', '.join(services))

    tasks, task_groups = dag_tasks()
    ids = [t for t, _ in tasks]
    missing = [t for t in ids if t not in nodes]
    assert not missing, f'DAG tasks missing from the diagram: {missing}'
    in_scheduler = [n for n, where in nodes.items() if 'airflow-scheduler' in where]
    extra = [n for n in in_scheduler if n not in ids]
    assert not extra, f'boxes in the scheduler that are not DAG tasks: {extra}'
    chain = [(a, b) for a, b in zip(ids, ids[1:])]
    absent = [pair for pair in chain if pair not in edges]
    assert not absent, f'the diagram does not draw these steps of the chain: {absent}'
    print(f'2. all {len(ids)} DAG tasks are in the scheduler, drawn as one chain in the DAG\'s order')

    for group in task_groups:
        drawn = sorted(n for n, where in nodes.items() if where and where[-1] == group)
        assert drawn == sorted(t for t, g in tasks if g == group), (group, drawn)
        print(f'3. the group {group} holds {", ".join(t for t, g in tasks if g == group)}')

    for reader in ('dashboard', 'mcp'):
        line = next((l for l in mermaid.splitlines() if re.search(rf'postgres\s*-->\|kestrel_reader[^|]*\|\s*{reader}\b', l)), None)
        assert line, f'{reader} does not read postgres as kestrel_reader in the diagram'
    print('4. the dashboard and the MCP server read the warehouse as kestrel_reader')

    assert PNG.exists() and PNG.stat().st_size > 10_000, 'docs/architecture.png is missing: python -m kestrel_m3.architecture'
    assert STAMP.exists() and STAMP.read_text().strip() == hashlib.sha256(mermaid.encode()).hexdigest(), \
        'docs/architecture.png was drawn from another version of the diagram: python -m kestrel_m3.architecture'
    print('5. docs/architecture.png is drawn from this diagram')
    print('PASS')


if __name__ == '__main__':
    main()
