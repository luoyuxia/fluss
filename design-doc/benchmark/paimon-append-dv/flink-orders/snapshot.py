# SPDX-License-Identifier: Apache-2.0
"""Reconstruct the exact Fluss build inputs and measurement classes in a scratch tree."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
CHECKOUT = HERE.parents[3]
INPUTS = {name: sha for sha, name in
          (line.split() for line in (HERE / 'inputs.sha256').read_text().splitlines())}

# Source modules used by the Flink 1.20 / Paimon reactor, including its test classpath.
MODULES = (
    'fluss-client', 'fluss-common', 'fluss-flink/fluss-flink-1.20',
    'fluss-flink/fluss-flink-common', 'fluss-lake/fluss-lake-paimon',
    'fluss-metrics/fluss-metrics-influxdb', 'fluss-metrics/fluss-metrics-jmx',
    'fluss-metrics/fluss-metrics-prometheus', 'fluss-protogen/fluss-protogen-generator',
    'fluss-protogen/fluss-protogen-maven-plugin', 'fluss-protogen/fluss-protogen-tests',
    'fluss-rpc', 'fluss-server', 'fluss-test-utils',
)
EXTRA = {
    '.gitignore', '.mvn/wrapper/maven-wrapper.properties', '.scalafmt.conf',
    'LICENSE', 'LICENSE-bin', 'NOTICE', 'NOTICE-bin', 'copyright.txt', 'mvnw',
    'fluss-flink/fluss-flink-common/README.md', 'pom.xml',
}
# These classes were compiled in the second pass or added after measurement.
LATER = {
    'ArrowUpsertBatch.java', 'ArrowUpsertBatchTest.java', 'FileIdRequest.java',
    'FileIdRequester.java', 'FileIdRequesterTest.java', 'FileIdReservationTest.java',
    'BucketCompactionPlanner.java', 'BucketCompactionPlannerTest.java',
}


def materialize(dest, name, files):
    for rel, original in files.items():
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(CHECKOUT / original, target)
    # The generated sources belong only to this invocation. Never patch the checkout.
    subprocess.run(['git', 'apply', '--no-index', '--unidiff-zero', HERE / (name + '.patch')],
                   cwd=dest, check=True, env=dict(os.environ, GIT_CEILING_DIRECTORIES=str(dest.parent)))
    digest = hashlib.sha256()
    for rel in sorted(files):
        data = (dest / rel).read_bytes()
        digest.update(rel.encode() + b'\0' + hashlib.sha256(data).digest())
    if digest.hexdigest() != INPUTS[name]:
        raise ValueError('Unexpected ' + name + ' sources. Use an unmodified benchmark checkout.')
    print('Verified', name, len(files), 'sources', flush=True)


def baseline(dest):
    tracked = subprocess.check_output(['git', 'ls-files', '-z'], cwd=CHECKOUT).decode().split('\0')
    prefixes = tuple(m + '/src/' for m in MODULES) + ('tools/',)
    materialize(dest, 'baseline', {
        f: f for f in tracked if (f in EXTRA or f.startswith(prefixes) or f.endswith('/pom.xml'))
        and Path(f).name not in LATER
    })


def probes(dest):
    mapping = {}
    for f in (HERE / 'overlay-files.txt').read_text().splitlines():
        rel = ('cn/' + Path(f).name if f.startswith('fluss-lake/') else
               'overrides/' + f.split('/src/main/java/')[1])
        mapping[rel] = f
    materialize(dest, 'probes', mapping)
