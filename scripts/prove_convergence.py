#!/usr/bin/env python3
"""Run the convergence argument at scale and print a report.

The pytest suite asserts convergence; this script demonstrates it, with numbers
you can quote and a seed you can rerun. Point it at a bigger workload than the
test suite uses when you want more confidence:

    python scripts/prove_convergence.py --sites 5 --rounds 30 --permutations 200
"""

from __future__ import annotations

import argparse
import random
import string
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from syncengine import RGA  # noqa: E402


def build_workload(rng, n_sites, rounds, edits_per_round):
    """Concurrent editing rounds: edit in isolation, then exchange everything."""
    replicas = [RGA(f"s{i}") for i in range(n_sites)]
    ops = []
    for _ in range(rounds):
        round_ops = []
        for replica in replicas:
            for _ in range(edits_per_round):
                if len(replica) == 0 or rng.random() < 0.72:
                    index = rng.randint(0, len(replica))
                    round_ops.extend(
                        replica.local_insert(index, rng.choice(string.ascii_lowercase))
                    )
                else:
                    round_ops.extend(replica.local_delete(rng.randrange(len(replica))))
        shuffled = round_ops[:]
        rng.shuffle(shuffled)
        for replica in replicas:
            replica.apply_many(shuffled)
        ops.extend(round_ops)
    return ops, replicas


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sites", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--edits", type=int, default=4, help="edits per site per round")
    parser.add_argument("--permutations", type=int, default=100)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    ops, replicas = build_workload(rng, args.sites, args.rounds, args.edits)
    reference = replicas[0].text

    print("Convergence report")
    print("=" * 58)
    print(f"  seed                {args.seed}")
    print(f"  concurrent sites    {args.sites}")
    print(f"  editing rounds      {args.rounds}")
    print(f"  operations          {len(ops)}")
    print(f"  final length        {len(reference)} chars visible")
    print(f"  tombstones          {len(replicas[0].nodes) - len(reference)}")
    print()
    print(f"Replaying all {len(ops)} operations in {args.permutations} random orders")
    print("-" * 58)

    failures = []
    for trial in range(args.permutations):
        order = ops[:]
        random.Random(args.seed * 100_003 + trial).shuffle(order)
        replica = RGA(f"t{trial}")
        replica.apply_many(order)
        if replica.text != reference or replica.pending_count:
            failures.append(trial)
        if (trial + 1) % max(1, args.permutations // 10) == 0:
            mark = "FAIL" if failures else "ok"
            print(f"  {trial + 1:>5} / {args.permutations} permutations   {mark}")

    print("-" * 58)
    if failures:
        print(f"DIVERGED on {len(failures)} permutation(s): {failures[:10]}")
        return 1

    print(f"All {args.permutations} delivery orders produced identical output.")
    print(f"Final document: {reference[:64]!r}{'...' if len(reference) > 64 else ''}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
