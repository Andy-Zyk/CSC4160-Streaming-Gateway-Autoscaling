"""Record actual HPA utilization and node consumption while experiments run."""
import argparse
import json
import subprocess
import time
from pathlib import Path


def sample(command):
    def get(*args):
        return subprocess.check_output([*command, *args], text=True).strip()

    hpa = json.loads(get('-n', 'streaming', 'get', 'hpa', 'gw-cpu', '-o', 'json'))['status']
    lines = get('top', 'nodes', '--no-headers').splitlines()
    node = lines[0].split() if lines else []
    metrics = hpa.get('currentMetrics') or []
    cpu = metrics[0]['resource']['current'].get('averageUtilization') if metrics else None
    return dict(time_utc=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                node_cpu=node[1] if len(node) > 1 else None,
                node_memory=node[3] if len(node) > 3 else None,
                cpu_percent_of_request=cpu,
                current=hpa['currentReplicas'], desired=hpa['desiredReplicas'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--container')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    command = ['kubectl']
    if args.container:
        command = ['docker', 'exec', args.container, 'kubectl']
    try:
        with args.output.open('x') as output:
            while True:
                print(json.dumps(sample(command)), file=output, flush=True)
                time.sleep(10)
    except KeyboardInterrupt:
        pass
