# SPDX-License-Identifier: Apache-2.0
"""Read archived measurements, or summarize a freshly completed run.py directory."""
import csv
import statistics
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def read(path):
    with path.open() as stream:
        return list(csv.DictReader(stream))


def report(path):
    inputs = {}
    cpu = {}
    print(path.name)
    for tag in ('B', 'C'):
        q = path / tag
        batches = read(q / 'batches.csv')[44:]
        times = read(q / 'rounds.csv')[44:]
        if len(times) != 384 or len(batches) != 384:
            raise ValueError('Missing measurements')
        for index, (io, timer) in enumerate(zip(batches, times), 1):
            if (int(io['batch']) != index or io['window'] != timer['window']
                    or io['snapshot'] != timer['snapshot'] or timer['events'] != '1024'):
                raise ValueError('Unmatched batch at ' + str(index))
        inputs[tag] = batches
        parent = sum(Decimal(row['cpu_s']) for row in times)
        tier = sum(Decimal(row.get('tier_s', 0)) for row in times)
        cpu[tag] = parent + tier
        elapsed = (int(times[-1]['end_ms']) - int(times[0]['start_ms'])) / 1000
        append, rewrite, merge, lookup = (
            sum(float(row[key]) for row in batches)
            for key in ('append', 'rewrite', 'merge_read', 'lookup')
        )
        print(f'{tag} CPU {parent:.2f} + {tier:.2f} = {cpu[tag]:.2f} s, elapsed {elapsed:.2f} s')
        print(f'  Parquet MiB  append {append:.2f}, rewrite {rewrite:.2f}, '
              f'merge read {merge:.2f}, lookup {lookup:.2f}')
        print(f'  WA {1 + rewrite / append:.2f}x, RA {(merge + lookup) / append:.2f}x')
        for n in (192, 384):
            for projection in ('full', 'two'):
                name = projection + str(n)
                scans = read(q / (name + '.csv'))
                expected = (path / name).read_text().strip()
                if [int(row['pass']) for row in scans] != list(range(-2, 5)):
                    raise ValueError('Incomplete scan ' + name)
                if any(row['sha256'] != expected or row['snapshot'] != times[n - 1]['snapshot']
                       or row['rows'] != batches[n - 1]['live'] for row in scans):
                    raise ValueError('Unexpected snapshot or digest at ' + name)
                seconds = statistics.median(float(row['wall_s']) for row in scans[2:])
                mib = statistics.median(int(row['bytes']) for row in scans[2:]) / 2**20
                print(f'  {name} {seconds:.3f} s, {mib:.2f} MiB, {scans[0]["rows"]} live rows')
    print(f"CPU saving {100 * (1 - cpu['C'] / cpu['B']):.2f}%")
    for large in (False, True):
        ix = [i for i, b in enumerate(inputs['B']) if (float(b['rewrite']) >= 16) == large]
        b, c = (sum(float(inputs[t][i]['cpu']) for i in ix) for t in ('B', 'C'))
        threshold = '>=16' if large else '<16'
        print(f'B rewrite {threshold} MiB, {len(ix)} batches, B {b:.2f} vs C {c:.2f} CPU s')


if __name__ == '__main__':
    paths = [Path(p) for p in sys.argv[1:]]
    for trial in paths or [ROOT / 'data' / name for name in ('mixed', 'mixed-moving')]:
        report(trial)
