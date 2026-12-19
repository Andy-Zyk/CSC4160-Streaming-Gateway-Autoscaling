"""Namespace-local discovery and scale API for the experiment runner."""
import asyncio
import ssl
from pathlib import Path

from aiohttp import ClientError, ClientTimeout

SERVICE = Path('/var/run/secrets/kubernetes.io/serviceaccount')


class GatewayPool:
    """HTTP observation shared by Kubernetes and loopback routing."""

    def __init__(self, session):
        self.session = session

    async def metrics(self, url):
        try:
            async with self.session.get(url + '/metrics', timeout=ClientTimeout(total=1)) as r:
                r.raise_for_status()
                return await r.json()
        except (ClientError, asyncio.TimeoutError):
            # A disappearing Pod will be absent on the next discovery pass.
            return None


class Cluster(GatewayPool):
    def __init__(self, session):
        super().__init__(session)
        self.context = ssl.create_default_context(cafile=str(SERVICE / 'ca.crt'))
        self.namespace = (SERVICE / 'namespace').read_text().strip()
        self.server = 'https://kubernetes.default.svc'

    async def api(self, path, body=None):
        headers = {'Authorization': 'Bearer ' + (SERVICE / 'token').read_text().strip()}
        method = 'GET'
        if body is not None:
            method = 'PATCH'
            headers['Content-Type'] = 'application/merge-patch+json'
        async with self.session.request(method, self.server + path, headers=headers,
                                        ssl=self.context, json=body, timeout=ClientTimeout(total=5)) as r:
            r.raise_for_status()
            return await r.json()

    async def scale(self, lane, target=None):
        path = f'/apis/apps/v1/namespaces/{self.namespace}/deployments/gw-{lane}/scale'
        body = None if target is None else {'spec': {'replicas': target}}
        return (await self.api(path, body))['spec']['replicas']

    async def pods(self, lane):
        path = f'/api/v1/namespaces/{self.namespace}/pods?labelSelector=app%3Dgw-{lane}'
        pods = (await self.api(path))['items']
        ready = {}
        scheduled = 0
        for pod in pods:
            status = pod['status']
            if status.get('phase') in ('Failed', 'Succeeded'):
                continue
            scheduled += int(bool(pod['spec'].get('nodeName')))
            if pod['metadata'].get('deletionTimestamp'):
                continue
            if status.get('podIP') and any(c['type'] == 'Ready' and c['status'] == 'True'
                                           for c in status.get('conditions', [])):
                ready[pod['metadata']['name']] = 'http://' + status['podIP'] + ':8080'
        return ready, scheduled
