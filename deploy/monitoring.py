"""Render Prometheus discovery and a provisioned, read-only Grafana dashboard."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.lab import LANES

items = []


def resource(kind, name, **fields):
    version = 'apps/v1' if kind == 'Deployment' else 'v1'
    items.append(dict(apiVersion=version, kind=kind, metadata=dict(name=name), **fields))


def install(name, image, port, node_port, files, env=None):
    labels = {'app': name}
    mounts, data = [], {}
    for path, content in files.items():
        key = path.rsplit('/', 1)[1]
        data[key] = content if isinstance(content, str) else json.dumps(content)
        mounts.append(dict(name='config', mountPath=path, subPath=key, readOnly=True))
    resource('ConfigMap', name, data=data)
    container = dict(name=name, image=image, volumeMounts=mounts,
                     env=[dict(name=k, value=v) for k, v in (env or {}).items()],
                     readinessProbe=dict(tcpSocket=dict(port=port), periodSeconds=2))
    spec = dict(automountServiceAccountToken=False, containers=[container],
                volumes=[dict(name='config', configMap=dict(name=name))])
    resource('Deployment', name, spec=dict(
        replicas=1, selector=dict(matchLabels=labels),
        template=dict(metadata=dict(labels=labels), spec=spec)))
    resource('Service', name, spec=dict(type='NodePort', selector=labels,
                                        ports=[dict(port=port, nodePort=node_port)]))


jobs = [dict(job_name='runner', static_configs=[dict(targets=['runner:9091'])])]
for lane in LANES:
    name = 'metrics-' + lane
    resource('Service', name, spec=dict(clusterIP='None', selector={'app': 'gw-' + lane},
                                        ports=[dict(port=8080)]))
    jobs.append(dict(job_name=lane, metrics_path='/prometheus',
                     dns_sd_configs=[dict(names=[name + '.streaming.svc.cluster.local'],
                                          type='A', port=8080, refresh_interval='2s')]))
config = {'global': {'scrape_interval': '1s', 'scrape_timeout': '900ms'},
          'scrape_configs': jobs}
install('prometheus', 'prom/prometheus:v3.5.0', 9090, 30001,
        {'/etc/prometheus/prometheus.yml': config})

panels = []
for title, unit, expr, legend in [
    ('Ready gateway replicas', 'short', 'sum by(job) (up{job!="runner"})', '{{job}}'),
    ('Timely completions / second · 5 s', 'reqps', 'rate(lab_timely[5s])', '{{lane}}'),
    ('Waiting at the gateway', 'short', 'lab_queued', '{{lane}}'),
    ('Upstream first content · median', 's', 'lab_upstream', '{{lane}}'),
    ('Guarded lane · requested vs ready', 'short',
     '{__name__=~"lab_ready|lab_desired|lab_target",lane="guard"}', '{{__name__}}'),
    ('Guarded lane · control decisions', 'short',
     'lab_action{lane="guard",reason!="observe"}', '{{reason}}'),
    ('Gateway CPU · cores', 'short', 'lab_cpu', '{{lane}}'),
    ('Longest chunk gap · median', 's', 'lab_gap', '{{lane}}'),
]:
    index = len(panels)
    panels.append(dict(id=index + 1, title=title, type='timeseries',
                       datasource=dict(type='prometheus', uid='metrics'),
                       gridPos=dict(x=12 * (index % 2), y=8 * (index // 2), w=12, h=8),
                       fieldConfig=dict(defaults=dict(unit=unit, min=0, custom=dict(
                           showPoints='always' if index == 5 else 'never')), overrides=[]),
                       targets=[dict(expr=expr, legendFormat=legend, refId='A')]))
dashboard = dict(uid='streaming', title='Streaming gateway experiments', schemaVersion=39,
                 refresh='5s', time={'from': 'now-5m', 'to': 'now'}, panels=panels)
datasource = dict(name='Prometheus', uid='metrics', type='prometheus', access='proxy',
                  url='http://prometheus:9090', isDefault=True)
provider = dict(name='Gateway', type='file', options=dict(path='/var/lib/grafana/dashboards'))
install('grafana', 'grafana/grafana:12.3.1', 3000, 30000, {
    '/etc/grafana/provisioning/datasources/source.yaml': dict(apiVersion=1, datasources=[datasource]),
    '/etc/grafana/provisioning/dashboards/provider.yaml': dict(apiVersion=1, providers=[provider]),
    '/var/lib/grafana/dashboards/gateway.json': dashboard,
}, {'GF_AUTH_ANONYMOUS_ENABLED': 'true', 'GF_AUTH_ANONYMOUS_ORG_ROLE': 'Viewer',
    'GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION': 'true', 'GF_ANALYTICS_REPORTING_ENABLED': 'false',
    'GF_PLUGINS_PREINSTALL_DISABLED': 'true', 'GF_AUTH_DISABLE_LOGIN_FORM': 'true'})
print(json.dumps(dict(apiVersion='v1', kind='List', items=items)))
