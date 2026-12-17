import subprocess
import sys
from pathlib import Path

MR = Path(__file__).resolve().parents[2] / "mapreduce"


def run(script, text, env=None):
    import os
    return subprocess.run([sys.executable, str(MR / script)], input=text, capture_output=True, text=True,
                          check=True, env={**os.environ, **(env or {})}).stdout


def test_two_job_pipeline_matches_expected():
    tsv = "s1\t1\tview\ns1\t2\tview\ns1\t2\tcart\ns2\t1\tview\ns2\t2\tview\ns2\t3\tview\ns3\t9\tpurchase\nbad line\n"
    mapped = run("mapper_sessions.py", tsv)
    shuffled = "".join(sorted(mapped.splitlines(keepends=True)))
    pairs = run("reducer_pairs.py", shuffled)
    combined = run("reducer_sum.py", "".join(sorted(pairs.splitlines(keepends=True))), {"MIN_SUPPORT": "1"})
    result = dict(line.split("\t") for line in combined.strip().splitlines())
    assert result == {"1,2": "2", "1,3": "1", "2,3": "1"}
