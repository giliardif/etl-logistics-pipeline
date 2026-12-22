import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
import unittest
from unittest.mock import patch
from fastapi.testclient import TestClient
from etl_pipeline import BASE_DIR, run_pipeline
from pipeline_server import create_app, PipelineRunner

HEADERS = {'X-Pipeline-Request': 'dashboard', 'Origin': 'http://testserver'}


def wait_finished(client, run_id):
    deadline = monotonic() + 8
    while monotonic() < deadline:
        run = client.get('/api/pipeline/runs/' + run_id).json()
        if run['status'] in ['success', 'failed']:
            return run
        sleep(.01)
    raise AssertionError('Execução não terminou')


class ServerTest(unittest.TestCase):
    def test_real_execution_publishes_report_without_touching_repository(self):
        original = (BASE_DIR / 'data/gold/report.json').read_bytes()
        with TemporaryDirectory() as temp:
            with TestClient(create_app(PipelineRunner(Path(temp), cooldown=0))) as client:
                self.assertEqual(client.get('/healthz').status_code, 200)
                self.assertIsNone(client.get('/api/pipeline').json()['latest_run'])
                response = client.post('/api/pipeline/runs', headers=HEADERS)
                self.assertEqual(response.status_code, 202)
                run_id = response.json()['id']
                run = wait_finished(client, run_id)
                self.assertEqual(run['status'], 'success')
                self.assertEqual(len(run['stages']), 5)
                self.assertTrue(all(s['status'] == 'success' and s['duration_ms'] >= 0 for s in run['stages']))
                report = client.get('/data/gold/report.json')
                self.assertEqual(report.headers['cache-control'], 'no-store')
                self.assertEqual(report.json()['run_id'], run_id)
                self.assertEqual(report.json()['quality']['accepted_rows'], 1200)
                self.assertEqual(len(report.json()['orders']), 1200)
                self.assertEqual(client.get('/api/pipeline').json()['latest_run']['id'], run_id)
                for artifact in ['gold/carrier_kpis.parquet','silver/orders_clean.parquet','bronze/orders_latest.parquet']:
                    self.assertTrue((Path(temp) / run_id / artifact).exists())
        self.assertEqual((BASE_DIR / 'data/gold/report.json').read_bytes(), original)

    def test_progress_and_duplicate_requests_attach_to_same_run(self):
        entered, release = Event(), Event()
        def controlled(**kwargs):
            kwargs['on_progress']({'stage': 'Extração', 'status': 'running'})
            entered.set()
            release.wait(5)
            return run_pipeline(**kwargs)
        with TemporaryDirectory() as temp:
            with TestClient(create_app(PipelineRunner(Path(temp), cooldown=0, pipeline=controlled))) as client:
                first = client.post('/api/pipeline/runs', headers=HEADERS).json()
                try:
                    self.assertTrue(entered.wait(2))
                    state = client.get('/api/pipeline/runs/' + first['id']).json()
                    self.assertEqual(state['status'], 'running')
                    self.assertEqual(state['stages'][0]['status'], 'running')
                    second = client.post('/api/pipeline/runs', headers=HEADERS)
                    self.assertEqual(second.status_code, 409)
                    self.assertEqual(second.json()['run']['id'], first['id'])
                finally:
                    release.set()
                self.assertEqual(wait_finished(client, first['id'])['status'], 'success')

    def test_failure_preserves_previous_report(self):
        def failure(**kwargs):
            kwargs['on_progress']({'stage': 'Extração', 'status': 'running'})
            raise RuntimeError('detalhe interno')
        with TemporaryDirectory() as temp:
            with TestClient(create_app(PipelineRunner(Path(temp), cooldown=0, pipeline=failure))) as client:
                previous = client.get('/data/gold/report.json').json()
                with self.assertLogs('pipeline_server', level='ERROR'):
                    run_id = client.post('/api/pipeline/runs', headers=HEADERS).json()['id']
                    run = wait_finished(client, run_id)
                self.assertEqual(run['status'], 'failed')
                self.assertEqual(run['stages'][0]['status'], 'failed')
                self.assertNotIn('detalhe interno', json.dumps(run))
                self.assertEqual(client.get('/data/gold/report.json').json(), previous)

    def test_origin_and_header_requirements_including_render_proxy(self):
        with TemporaryDirectory() as temp:
            with TestClient(create_app(PipelineRunner(Path(temp)))) as client:
                self.assertEqual(client.post('/api/pipeline/runs').status_code, 403)
                self.assertEqual(client.post('/api/pipeline/runs', headers={**HEADERS, 'Origin':'https://other.example'}).status_code, 403)
                self.assertIsNone(client.get('/api/pipeline').json()['latest_run'])
                with patch.dict('os.environ', {'RENDER_EXTERNAL_URL':'https://preview.onrender.com'}):
                    response = client.post('/api/pipeline/runs', headers={**HEADERS, 'Origin':'https://preview.onrender.com'})
                    self.assertEqual(response.status_code, 202)
                    self.assertEqual(wait_finished(client,response.json()['id'])['status'],'success')

    def test_cooldown_unknown_run_and_static_routes(self):
        with TemporaryDirectory() as temp:
            runner = PipelineRunner(Path(temp), cooldown=30)
            with TestClient(create_app(runner)) as client:
                run_id = client.post('/api/pipeline/runs', headers=HEADERS).json()['id']
                wait_finished(client, run_id)
                deadline = monotonic()+2
                while runner.active and monotonic()<deadline:
                    sleep(.01)
                response = client.post('/api/pipeline/runs', headers=HEADERS)
                self.assertEqual(response.status_code, 429)
                self.assertGreater(int(response.headers['retry-after']), 0)
                self.assertEqual(client.get('/api/pipeline/runs/unknown').status_code, 404)
                self.assertEqual(client.get('/').status_code, 200)
                self.assertEqual(client.get('/assets/pipeline.js').status_code, 200)
                for private in ['/pipeline_server.py','/.git/config','/data/silver/orders_clean.parquet']:
                    self.assertEqual(client.get(private).status_code, 404)


if __name__ == '__main__':
    unittest.main()
