# SPDX-License-Identifier: Apache-2.0
"""Build an isolated test reactor and run the two benchmark paths, in order."""
import argparse
import csv
import hashlib
import os
import platform
import shutil
import subprocess as sp
import sys
import tempfile
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path
from zipfile import ZipFile

from snapshot import INPUTS, baseline, probes

ROOT = Path(__file__).resolve().parent
JAR_HASH = '48129e281200fdef8460d0097773ddcd4b32b9d33a78e32e288d6140076e1e3e'
JAR_PATH = '~/.m2/repository/org/apache/paimon/paimon-ali-format-jdk11/2-ali-6.3/paimon-ali-format-jdk11-2-ali-6.3.jar'
FLAGS = ['-XX:G1HeapRegionSize=4m', '-Xms2g', '-XX:ActiveProcessorCount=8']
PYTHON = [sys.executable, '-B']
os.environ['LC_ALL'] = 'C'


def require(ok, message):
    if not ok:
        raise RuntimeError(str(message))


def digest(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(2**20), b''):
            h.update(block)
    return h.hexdigest()


def run(cmd, cwd, log, *, stdout=None, **kwargs):
    with (cwd / log).open('wb') as err:
        status = sp.call(list(map(str, cmd)), cwd=cwd, stdout=stdout or err, stderr=err, **kwargs)
    require(status == 0, f'{cmd[0]} exited {status}. See {cwd / log}')


def cp(*items):
    return os.pathsep.join(str(p) for p in items if p)


def rows(f):
    with f.open() as stream:
        return list(csv.DictReader(stream))


def build(cache, offline):
    cache.mkdir(exist_ok=True, parents=True)
    project = cache / 'src'
    marker = cache / 'built'
    version = INPUTS['baseline'] + os.environ['JAVA_HOME'] + str(project)
    if not marker.exists() or marker.read_text() != version:
        require(not project.exists(), 'Use a fresh --work-dir for this build. See ' + str(cache / 'maven.log'))
        print('Building pinned Fluss sources', cache / 'maven.log', flush=True)
        baseline(project)
        (project / 'mvnw').chmod(0o755)
        run(['./mvnw', *(['-o'] if offline else []), '-B', '-ntp', '-pl', 'fluss-lake/fluss-lake-paimon',
             '-am', 'package', '-Dtest=FlussRecordAsPaimonRowTest', '-Dsurefire.failIfNoSpecifiedTests=false'],
            project, cache / 'maven.log')
        marker.write_text(version)
    report = project / 'fluss-lake/fluss-lake-paimon/target/surefire-reports'
    tree = ET.parse(next(report.glob('TEST-*FlussRecordAsPaimonRowTest.xml')))
    libs = tree.find(".//property[@name='surefire.test.class.path']").get('value').rstrip(os.pathsep)
    for item in libs.split(os.pathsep):
        require(Path(item).exists(), f'Missing {item}. Rebuild with a fresh --work-dir.')
    return libs


def compile_harness(d, libs, java_writer):
    shutil.copytree(ROOT / 'src', d / 'src')
    if (d / 'core.sha256').is_file():
        history = d / 'src/query/History.java'
        history.write_text(history.read_text().replace('live != 819200', 'live != 819200 + 256 * (id - 20)'))
    probes(d / 'src')
    for mode in ('bf', 'cn'):
        shutil.copyfile(d / 'src/FlinkInput.java', d / 'src' / mode / 'FlinkInput.java')
    if java_writer:
        from java_writer import adapt
        adapt(d / 'src')

    def compile_to(name, path, sources, flags=()):
        run(['javac', *flags, '-proc:none', '-encoding', 'UTF-8', '-cp', path, '-d', name, *sorted(sources)],
            d, name + ('-java8.log' if flags else '.log'))

    src = d / 'src'
    # The client, KV and record changes were compiled for Java 8. The tiering probes used JDK 11.
    sources = set((src / 'overrides').rglob('*.java'))
    legacy = {p for p in sources if p.relative_to(src / 'overrides/org/apache/fluss').as_posix().startswith(
        ('client/table/', 'client/write/', 'record/', 'server/'))}
    require(len(legacy) == 11 and len(sources) == 27, 'Incomplete source overlay')
    compile_to('overrides', libs, sources - legacy)
    compile_to('overrides', libs, legacy, ['-source', '8', '-target', '8'])
    common = cp(d / 'overrides', libs)
    for mode in ('bf', 'cn'):
        compile_to(mode, common, [d / 'Input.java', src / 'LakeIO.java', *src.joinpath(mode).glob('*.java')])
    for f in (d / 'bf').glob('FlinkInput*.class'):
        require(digest(f)==digest(d/'cn'/f.name), 'Source bytecode differs')
    compile_to('query', cp(d / 'bf', common), src.joinpath('query').glob('*.java'))
    (d / 'manifest').write_text('Premain-Class: LakeIO\n')
    with ZipFile(d / 'check.jar', 'w') as agent:
        agent.write(d / 'manifest', 'META-INF/MANIFEST.MF')
        for file in (d / 'bf').glob('LakeIO*.class'):
            agent.write(file, file.name)
    if platform.system() == 'Darwin' and shutil.which('clang'):
        run(['clang', '-O2', src / 'threads.c', '-o', 'threads'], d, 'clang.log')
    else:
        (d / 'threads').write_text('#!/bin/sh\nexit 0\n')
        (d / 'threads').chmod(0o755)
    return common


def generate(d):
    run(['java', '-Xmx1200m', '-cp', 'bf', 'Input', 'input.bin', 'hotkeys.bin'], d, 'input.log')
    if (d / 'core.sha256').is_file():
        require(digest(d / 'hotkeys.bin') == INPUTS['events.bin'], 'Event order mismatch')
        shutil.copyfile(d / 'hotkeys.bin', d / 'events.bin')
    run(PYTHON + ['prepare.py'], d, 'input-check.log')
    require(digest(d / 'input.bin') == (d / 'input.sha256').read_text().split()[0], 'Input digest mismatch')


def live_count(d, n):
    return 819200 + 256 * (24 + n) if (d / 'events.bin').is_file() else 819200


def launch(d, tag, common, plugin):
    q = d / tag
    tmp = q / 'tmp'
    tmp.mkdir(parents=True)
    env = dict(os.environ, TMPDIR=str(tmp))
    args = ['java', *FLAGS, '-Xmx8g', '-XX:MaxDirectMemorySize=6g',
            '-DinputHash=' + (d / 'input.sha256').read_text().split()[0],
            '-Dexpected=' + (d / 'expected').read_text().strip(), '-Dwal.codec=ZSTD', '-Duplink=true',
            '-DautoCompact=true', '-DminFiles=5', '-Dformat=ARROW', '-Dimage=WAL', '-Doffset=true',
            '-DnativeParquet=' + str(bool(plugin)).lower(), '-Djava.io.tmpdir=' + str(tmp),
            '-Dfile.encoding=UTF-8', '-javaagent:' + str(d / 'check.jar'), '-cp',
            cp(d / ('bf' if tag == 'B' else 'cn'), plugin, common), 'Pilot', tag]
    print('Writing', tag, q / 'log', flush=True)
    with (d / 'input.bin').open('rb') as data, (q / 'log').open('wb') as log, (q / 'threads.tsv').open('wb') as samples:
        with sp.Popen(args, cwd=q, env=env, stdin=data, stdout=log, stderr=log) as process:
            with sp.Popen([d / 'threads', str(process.pid)], cwd=q, stdout=samples):
                status = process.wait()
    require(not status, f'{tag} failed. See {q / "log"} and {q / "tier/log"}')
    lines = set((q / 'log').read_text(errors='replace').splitlines())
    need = {'DONE', 'CHECK rows=' + str(live_count(d, 384)),
            'INPUT ' + (d / 'input.sha256').read_text().split()[0], 'RESULT ' + (d / 'expected').read_text().strip()}
    require(not (need - lines), need - lines)
    times = rows(q / 'rounds.csv')
    require([int(r['window']) for r in times] == list(range(428)), 'Missing rounds')
    require(all(int(r['snapshot']) < int(s['snapshot']) for r, s in zip(times, times[1:])), 'Snapshot sequence')
    import re
    content = (q / 'log').read_text(errors='replace')
    ingress = re.findall(r'^UPSTREAM (\d+) (\d+) (\d+)$', content, re.M)
    require(len(ingress) == len(times), 'Missing completed source checkpoints')
    prev = -1
    cumulative = 0
    for (idx, ch, n), row in zip(ingress, times):
        cumulative += int(n)
        require(idx == row['window'] and n == row['events'] and int(ch) > prev, 'Checkpoint coverage')
        if tag=='C':
            require(cumulative==int(row['log_end_offset']), 'Upsert mismatch')
        prev = int(ch)
    require('INGRESS parallelism=1 checkpointMs=1000 sink='+('PaimonSink' if tag=='B' else 'FlussSink') in lines, 'Unexpected ingress')
    (q / 'VERIFIED').touch()
    return times


def scan(d, tag, common, times):
    q = d / tag
    table, = (q / 'tmp').glob('*/warehouse/fluss.db/pilot')
    path = cp(d / 'query', d / 'bf', common)
    for n in [192, 384]:
        count = str(live_count(d, n))
        snap = times[n + 43]['snapshot']
        print('Scanning', tag, n, 'snapshot', snap, flush=True)
        for mode, reader in [('full', 'Read'), ('two', 'ReadTwo')]:
            name = mode + str(n)
            expected = (d / name).read_text().strip()
            with (q / (name + '.csv')).open('wb') as f:
                run(['java', *FLAGS, '-Xmx6g', '-Djava.io.tmpdir=' + str(q / 'tmp'),
                     '-javaagent:' + str(d / 'check.jar'), '-cp', path, reader, table, expected, snap, count],
                    q, name + '.log', stdout=f)
            scans = rows(q / (name + '.csv'))
            require([int(r['pass']) for r in scans] == list(range(-2, 5)), 'Incomplete scans')
            require(all(r['rows'] == count and r['sha256'] == expected and r['snapshot'] == snap and
                        int(r['bytes']) == sum(int(r[k]) for k in ('parquet_bytes', 'index_bytes', 'other_bytes'))
                        for r in scans), 'Scan mismatch')
        with (q / f'dvs{n}.csv').open('wb') as f:
            run(['java', '-Xmx512m', '-cp', path, 'FileDvs', table, snap, count], q, f'dvs{n}.log', stdout=f)
        dv = rows(q / f'dvs{n}.csv')
        require(sum(int(x['rows']) - int(x['deleted']) for x in dv) == int(count), 'DV cardinality')
    cmd = ['java', '-Xmx2g', '-XX:ActiveProcessorCount=6', '-cp', path]
    run([*cmd, 'Levels', table.parents[1], q / 'levels.csv'], q, 'levels.log')
    if tag == 'C':
        with (q / 'history.csv').open('wb') as f:
            run([*cmd, 'History', table], q, 'history.log', stdout=f)
    (q / 'SCANNED').touch()


def check_path(d, tag, native, times):
    q = d / tag
    if tag == 'B':
        readers = rows(q / 'readers.csv')
        require(all(r['kind'] == 'java_reader' for r in readers), 'Unexpected reader')
        require({(r['stage'],r['cols']) for r in readers} == {('merge','258'), ('lookup','3')}, 'B readers')
        m = Counter()
        for r in rows(q / 'native.csv'):
            m.update({k: int(v) for k, v in r.items() if k != 'window'})
        require(bool(m['compaction_flush']) == native and bool(m['java_rows']) != native, m)
    else:
        m = Counter()
        for name in ['meters.csv', 'tier/meters.csv']:
            for r in rows(q / name):
                m[r['metric']] += int(r['value'])
        total = sum(int(x['events']) for x in times)
        require(m['wireRows'] == m['arrowRows'] == total and m['javaReader'] and not m['nativeReader'], m)
        require(m['directRows'] == (total if native else 0) and m['appendedRows'] == (0 if native else total), m)
        picks = [s.split(',') for s in (q / 'tier/log').read_text().splitlines() if s.startswith('PICK,')]
        live = sum(int(r[7]) - int(r[8]) for r in picks)
        require(m['compactRows'] == live > 0 and bool(m['compactFlush']) == native, (m, live))
    print(tag, 'reader and writer checks passed', flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('profile', choices=['mixed', 'mixed-moving', 'all'])
    p.add_argument('--writer', choices=['native', 'java'], required=True)
    p.add_argument('--work-dir', type=Path, default=Path('work'))
    p.add_argument('--offline', action='store_true', help='Maven offline, requires warm cache')
    p.add_argument('--keep-tables', action='store_true', help='keep generated input and temporary warehouses')
    args = p.parse_args()
    require(sys.version_info >= (3, 9) and __debug__, 'Use Python >= 3.9 without -O')
    require(os.environ.get('JAVA_HOME'), 'Set JAVA_HOME to a JDK 11 installation')
    os.environ['PATH'] = str(Path(os.environ['JAVA_HOME']) / 'bin') + os.pathsep + os.environ['PATH']
    require(sp.check_output(['javac', '-version'], stderr=sp.STDOUT).startswith(b'javac 11.'), 'Use JDK 11')
    work = args.work_dir.resolve()
    require(not any(ch in str(work) for ch in [',', ':', '\n', ' ']), 'Use a work directory without spaces, commas or colons')
    plugin = None
    if args.writer == 'native':
        plugin = Path(os.environ.get('PAIMON_NATIVE_JAR', JAR_PATH)).expanduser().resolve()
        # macOS system launchers can strip DYLD_LIBRARY_PATH. Set it inside Python.
        if platform.system() == 'Darwin' and os.environ.get('PAIMON_NATIVE_LIBS'):
            os.environ['DYLD_LIBRARY_PATH'] = os.environ['PAIMON_NATIVE_LIBS']
        require(plugin.is_file(), f'Missing {plugin}. Set PAIMON_NATIVE_JAR or use --writer java for a separate control.')
        require(digest(plugin) == JAR_HASH, 'The native jar differs from the benchmark. See README.md.')
    libs = build(work / 'build', args.offline)
    for profile in (['mixed', 'mixed-moving'] if args.profile == 'all' else [args.profile]):
        d = Path(tempfile.mkdtemp(dir=work, prefix=profile + '-' + args.writer + '-'))
        print('Trial', d, flush=True)
        shutil.copytree(ROOT / 'profiles' / profile, d, dirs_exist_ok=True)
        shutil.copytree(ROOT / 'analysis', d, dirs_exist_ok=True)
        (d / 'writer.txt').write_text(args.writer + '\n')
        common = compile_harness(d, libs, plugin is None)
        generate(d)
        cpu = {}
        for tag in ('B', 'C'):
            times = launch(d, tag, common, plugin)
            check_path(d, tag, bool(plugin), times)
            scan(d, tag, common, times)
            run(PYTHON + ['check.py', tag], d, tag + '-check.log')
            cpu[tag] = sum(float(r['cpu_s']) + float(r.get('tier_s', 0)) for r in times[44:])
            if not args.keep_tables:
                shutil.rmtree(d / tag / 'tmp')
        run(PYTHON + ['check.py'], d, 'check.log')
        run(PYTHON + ['layers.py'], d, 'layers.log')
        run(PYTHON + ['segments.py', 'B', 'C'], d, 'segments.log')
        print(f"{args.writer} {profile} B={cpu['B']:.2f}s C={cpu['C']:.2f}s CPU saved={100*(1-cpu['C']/cpu['B']):.1f}%")
        if not args.keep_tables:
            (d / 'input.bin').unlink()
        (d / 'PASSED').touch()
        print('PASSED', d, flush=True)


if __name__ == '__main__':
    main()
