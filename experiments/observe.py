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
    node = get('top', 'nodes', '--no-headers').splitlines()[0].split()
    metrics = hpa.get('currentMetrics') or []
    cpu = metrics[0]['resource']['current'].get('averageUtilization') if metrics else None
    return dict(time_utc=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                node_cpu=node[1], node_memory=node[3], cpu_percent_of_request=cpu,
                current=hpa['currentReplicas'], desired=hpa['desiredReplicas'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--container')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    command = ['kubectl']
    if args.container:
        command = ['docker', 'exec', args.container, 'k3s', 'kubectl']
    with args.output.open('x') as output:
        while True:
            print(json.dumps(sample(command)), file=output, flush=True)
            time.sleep(10)
