"""Render the benchmark as a Kubernetes List for kubectl apply."""
import json
import sys
import os
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.lab import LANES
from src.study import BLOCKS

followup = os.getenv('FOLLOWUP') == '1'
if followup:
    LANES = (*LANES, 'confirmed')
IMAGE = 'csc4160/gateway:followup' if followup else 'csc4160/gateway:lab'
study = os.getenv('STUDY_ENV')
if study:
    followup = True
    batches = ('A1', 'A2') if study == 'aws' else ('L1',)
    LANES = tuple(dict.fromkeys(case.lane for batch in batches
                                for _, cases in BLOCKS[batch] for case in cases))
    IMAGE = os.environ['STUDY_IMAGE']
    if study == 'p1':
        from src.p1 import LANES
items = []


def add(kind, name, version='v1', **fields):
    items.append(dict(apiVersion=version, kind=kind, metadata=dict(name=name), **fields))


def deployment(name, container, replicas=1, account=None):
    spec = dict(containers=[container], automountServiceAccountToken=bool(account),
                terminationGracePeriodSeconds=30)
    if account:
        spec['serviceAccountName'] = account
    if study == 'aws':
        role = 'gateway' if name.startswith('gw-') else 'control'
        spec['nodeSelector'] = {'study-role': role}
    labels = dict(app=name)
    add('Deployment', name, 'apps/v1', spec=dict(
        replicas=replicas, selector=dict(matchLabels=labels),
        template=dict(metadata=dict(labels=labels), spec=spec)))


def service(name, port, node=None):
    entry = dict(port=port, targetPort=port)
    if node:
        entry['nodePort'] = node
    add('Service', name, spec=dict(selector=dict(app=name), ports=[entry],
                                   type='NodePort' if node else 'ClusterIP'))


def app(role, lane):
    name = role + '-' + lane
    gateway = role == 'gw'
    args = ['gateway' if gateway else 'upstream', '--host', '0.0.0.0', '--port', '8080']
    if gateway:
        args.extend(['--upstream', f'http://up-{lane}:8080'])
    resources = dict(requests=dict(cpu='100m', memory='48Mi'),
                     limits=dict(cpu='500m', memory='128Mi'))
    container = dict(name=role, image=IMAGE, imagePullPolicy='IfNotPresent', args=args,
                     ports=[dict(containerPort=8080)], resources=resources,
                     readinessProbe=dict(httpGet=dict(path='/metrics', port=8080),
                                         periodSeconds=1, failureThreshold=2))
    if gateway:
        container['lifecycle'] = {'preStop': {'sleep': {'seconds': 2}}}
    deployment(name, container, replicas=4 if gateway and lane == 'four' else 1)
    service(name, 8080, 30002 if gateway and lane == 'guard' and not followup else None)


for lane in LANES:
    app('up', lane)
    app('gw', lane)

rbac = 'rbac.authorization.k8s.io/v1'
add('ServiceAccount', 'runner')
add('Role', 'runner', rbac, rules=[
    dict(apiGroups=[''], resources=['pods'], verbs=['list']),
    dict(apiGroups=['apps'], resources=['deployments/scale'], verbs=['get']),
    dict(apiGroups=['apps'], resources=['deployments/scale'], verbs=['patch'],
         resourceNames=['gw-' + lane for lane in LANES if lane != 'cpu'])])
add('RoleBinding', 'runner', rbac,
    subjects=[dict(kind='ServiceAccount', name='runner')],
    roleRef=dict(apiGroup='rbac.authorization.k8s.io', kind='Role', name='runner'))
deployment('runner', dict(name='runner', image=IMAGE, imagePullPolicy='IfNotPresent',
                          command=['sleep', 'infinity'],
                          env=([dict(name='STUDY_ENV', value=study),
                                dict(name='STUDY_IMAGE', value=IMAGE)] if study else
                               [dict(name='FOLLOWUP', value='1' if followup else '0')]),
                          resources=dict(requests=dict(cpu='500m', memory='128Mi'))),
           account='runner')
service('runner', 9091)
if not followup:
    add('HorizontalPodAutoscaler', 'gw-cpu', 'autoscaling/v2', spec=dict(
        minReplicas=1, maxReplicas=4,
        scaleTargetRef=dict(apiVersion='apps/v1', kind='Deployment', name='gw-cpu'),
        metrics=[dict(type='Resource', resource=dict(name='cpu', target=dict(
            type='Utilization', averageUtilization=60)))],
        behavior=dict(scaleDown=dict(stabilizationWindowSeconds=8))))
print(json.dumps(dict(apiVersion='v1', kind='List', items=items)))
