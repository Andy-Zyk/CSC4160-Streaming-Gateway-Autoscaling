"""Check the archived Windows K3s trial identities and their derived outputs."""
import json
from pathlib import Path

from experiments.evaluate import evaluate, read
from experiments.explorer import build


ROOT = Path(__file__).resolve().parents[1] / 'results'
ARCHIVE = ROOT / 'validation'


def test_validation_summary_matches_raw_trials():
    config = json.loads((ARCHIVE / 'manifest.json').read_text())
    runs = evaluate(ARCHIVE, config['seeds'], config['scenarios'], config['lanes'])
    assert runs == json.loads((ROOT / 'validation.json').read_text())
    assert sum(r['offered'] for g in runs.values() for lane in g['runs'].values()
               for r in lane) == 15780


def test_release_decisions_have_fresh_measurements():
    for path in ARCHIVE.glob('*-confirmed.json.gz'):
        trial = read(path)
        decisions = [s for s in trial['samples'] if s['reason'] == 'recovered']
        assert bool(decisions) == (trial['scenario'] == 'mixed')
        for sample in decisions:
            assert sample['observed'] == sample['ready']
            assert sample['fresh_count'] >= 3
            assert 0 < sample['fresh_max'] < .16 <= sample['upstream']


def test_viewer_is_reproducible(tmp_path):
    output = tmp_path / 'explorer.html'
    build(ARCHIVE, output)
    assert output.read_text(encoding='utf-8') == (ROOT / 'explorer.html').read_text(encoding='utf-8')
