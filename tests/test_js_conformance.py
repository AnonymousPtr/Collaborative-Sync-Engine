"""The browser port must agree with the Python engine, character for character.

The demo ships a second implementation of the same algorithm in JavaScript. Two
ports of one algorithm drift, and here a drift would not be cosmetic: a browser
peer that ordered concurrent inserts differently from a server-side replay would
show users different documents and call it converged.

So the Python engine generates real concurrent workloads, Node replays them
through ``demo/rga.js`` in shuffled orders, and the texts have to match exactly.

Skipped when Node is unavailable, so the suite still runs on a machine without it.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from syncengine.ops import encode_op
from tests.test_convergence import generate_workload

NODE = shutil.which("node")
RUNNER = Path(__file__).resolve().parent.parent / "scripts" / "conformance.js"

pytestmark = pytest.mark.skipif(NODE is None, reason="node is not installed")


def run_js(ops, trials=10):
    payload = json.dumps({"ops": [encode_op(op) for op in ops], "trials": trials})
    result = subprocess.run(
        [NODE, str(RUNNER)],
        input=payload,
        capture_output=True,
        text=True,
        timeout=120,
    )
    if result.returncode != 0:
        pytest.fail(f"conformance runner failed:\n{result.stderr}")
    return json.loads(result.stdout)


@pytest.mark.parametrize("seed", [0, 1, 2, 3, 4, 7, 11, 19])
def test_js_matches_python_on_generated_workloads(seed):
    ops, replicas = generate_workload(seed)
    expected = replicas[0].text

    out = run_js(ops, trials=10)

    assert all(count == 0 for count in out["pending"]), "JS left ops stranded"
    for trial, text in enumerate(out["texts"]):
        assert text == expected, (
            f"JS and Python disagree on seed={seed} trial={trial}\n"
            f"  python: {expected!r}\n"
            f"  js:     {text!r}"
        )


def test_js_matches_python_on_the_tie_break_case():
    """The narrowest case that would expose a comparison-order mistake."""
    from syncengine import RGA

    a, b = RGA("a"), RGA("b")
    ops = a.local_insert(0, "A") + b.local_insert(0, "B")
    a.apply_many(ops)
    b.apply_many(ops)
    assert a.text == b.text == "BA"

    out = run_js(ops, trials=6)
    assert set(out["texts"]) == {"BA"}


def test_js_handles_deletes_and_tombstones():
    from syncengine import RGA

    doc = RGA("a")
    ops = doc.local_insert(0, "abcdef")
    ops += doc.local_delete(1, 2)

    out = run_js(ops, trials=8)
    assert set(out["texts"]) == {doc.text}
    assert doc.text == "adef"
