#!/usr/bin/env python3
"""Dependency-free structural validation of the handoff package.
It does not replace buf lint, real DeepFlow contract tests or Go integration tests.
"""
from pathlib import Path
import csv,json,sys
ROOT=Path(__file__).resolve().parents[1]
required=[
    'README.md','buf.yaml','buf.gen.yaml','go.mod','Makefile',
    'proto/alert/event/v1/event.proto','proto/alert/ingest/v1/ingest.proto',
    'contracts/external/deepflow/v7.2.3/bridge.schema.json',
    'planning/backlog.csv','planning/week_schedule.csv',
    'migrations/0001_initial.up.sql',
    'planning/DEVELOPMENT_LOG.md',
    'scripts/dev_up.sh','etc/config.yaml','scripts/breaking_drill.sh','deploy/test/pg-test.yaml','Dockerfile','deploy/dev/docker-compose.yaml','scripts/smoke_e2e.sh',
    'docs/09-测试与验收.md','docs/10-研发排期与里程碑.md',
    'docs/13-分阶段任务验收标准.md'
]
for item in required:
    assert (ROOT/item).is_file(),f'missing: {item}'
for file in ROOT.rglob('*.json'):
    json.loads(file.read_text(encoding='utf-8'))
for file in ROOT.rglob('*.proto'):
    content=file.read_text(encoding='utf-8')
    assert 'syntax =' in content and 'package ' in content, file
with (ROOT/'planning/backlog.csv').open(newline='',encoding='utf-8-sig') as f:
    tasks=list(csv.DictReader(f))
assert len(tasks)>=40, f'expected >=40 tasks; got {len(tasks)}'
with (ROOT/'planning/week_schedule.csv').open(newline='',encoding='utf-8-sig') as f:
    weeks=list(csv.DictReader(f))
assert len(weeks)==33 and {r['week'] for r in weeks}=={f'W{i:02d}' for i in range(1,34)}
# MANIFEST.sha256 integrity gate (R31g): the handoff manifest must cover every
# git-tracked file with a CURRENT hash — it had silently gone stale with zero
# consumers. Regenerate after any file change with `make manifest`.
import hashlib,subprocess
manifest=ROOT/'MANIFEST.sha256'
assert manifest.is_file(),'MANIFEST.sha256 missing — run: make manifest'
expected={}
for line in manifest.read_text(encoding='utf-8').splitlines():
    if line.strip():
        h,path=line.split(None,1)
        expected[path]=h
tracked=subprocess.run(['git','-c','core.quotepath=false','ls-files'],cwd=ROOT,capture_output=True,text=True,check=True).stdout.splitlines()
current={'./'+p for p in tracked if p!='MANIFEST.sha256'}
assert set(expected)==current,f'MANIFEST file set drifted (+{len(current-set(expected))} new/-{len(set(expected)-current)} removed) — run: make manifest'
stale=[p for p in sorted(current) if hashlib.sha256((ROOT/p[2:]).read_bytes()).hexdigest()!=expected[p]]
assert not stale,f'MANIFEST stale hashes: {stale[:5]}{"..." if len(stale)>5 else ""} — run: make manifest'
print(f'OK: {len(required)} required files, {len(tasks)} backlog items, {len(weeks)} schedule weeks, MANIFEST {len(expected)} files verified; JSON parsed.')
