"""The convergence proof.

The claim under test: for a fixed set of operations, the final document is
identical no matter what order the operations are delivered in. That is the
property a sequence CRDT has to have, and the only honest way to show it is to
generate real concurrent workloads and hammer them with randomized delivery.

Structure of each test:

1. **Generate** a workload against N replicas that edit concurrently and sync in
   rounds, so operations are causally valid but genuinely interleaved. The
   generator asserts the replicas agree after each sync, which alone catches most
   ordering bugs.
2. **Replay** the collected operations into fresh replicas in many random
   permutations, and assert every replica lands on the same text as the
   reference.

Randomness is seeded, so a failure is reproducible from the seed in the test id
rather than being a one-off.
"""

import random
import string

import pytest

from syncengine import RGA

SEEDS = list(range(25))


def generate_workload(seed, n_sites=3, rounds=10, edits_per_round=3):
    """Drive N replicas through interleaved concurrent editing rounds.

    Within a round each replica edits its own state, unaware of what its peers are
    doing in the same round, which is what makes the operations concurrent. At the
    end of a round everyone exchanges everything, so the next round's edits are
    anchored to nodes that actually exist.

    Returns (all_ops, replicas).
    """
    rng = random.Random(seed)
    replicas = [RGA(f"s{i}") for i in range(n_sites)]
    all_ops = []

    for _ in range(rounds):
        round_ops = []
        for replica in replicas:
            for _ in range(edits_per_round):
                # Bias toward inserts so the document grows rather than collapsing.
                if len(replica) == 0 or rng.random() < 0.72:
                    index = rng.randint(0, len(replica))
                    char = rng.choice(string.ascii_lowercase)
                    round_ops.extend(replica.local_insert(index, char))
                else:
                    index = rng.randrange(len(replica))
                    round_ops.extend(replica.local_delete(index))

        # Full exchange. Deliver in a shuffled order here too, so the generator
        # itself is exercising out-of-order delivery.
        shuffled = round_ops[:]
        rng.shuffle(shuffled)
        for replica in replicas:
            replica.apply_many(shuffled)

        texts = {r.text for r in replicas}
        assert len(texts) == 1, f"replicas diverged mid-generation: {texts}"
        assert all(r.pending_count == 0 for r in replicas)

        all_ops.extend(round_ops)

    return all_ops, replicas


@pytest.mark.parametrize("seed", SEEDS)
def test_same_ops_in_any_order_reach_the_same_state(seed):
    """The central property: delivery order cannot change the final document."""
    ops, generators = generate_workload(seed)
    reference = generators[0].text

    for trial in range(20):
        rng = random.Random((seed + 1) * 1000 + trial)
        shuffled = ops[:]
        rng.shuffle(shuffled)

        replica = RGA(f"replay{trial}")
        replica.apply_many(shuffled)

        assert replica.pending_count == 0, "operations left stranded in the buffer"
        assert replica.text == reference, (
            f"divergence on seed={seed} trial={trial}\n"
            f"  expected: {reference!r}\n"
            f"  got:      {replica.text!r}"
        )


@pytest.mark.parametrize("seed", SEEDS[:10])
def test_redelivery_of_every_op_changes_nothing(seed):
    """Idempotency at workload scale: duplicates are absorbed silently."""
    ops, generators = generate_workload(seed)
    reference = generators[0].text

    rng = random.Random(seed)
    doubled = ops + ops
    rng.shuffle(doubled)

    replica = RGA("dupes")
    replica.apply_many(doubled)

    assert replica.pending_count == 0
    assert replica.text == reference


@pytest.mark.parametrize("seed", SEEDS[:10])
def test_partial_delivery_then_completion_converges(seed):
    """A replica fed a random half, then the rest, still lands on the same state.

    This is the shape of a client that was offline for a while: a big arbitrary
    gap, then a catch-up batch.
    """
    ops, generators = generate_workload(seed)
    reference = generators[0].text

    rng = random.Random(seed * 31)
    shuffled = ops[:]
    rng.shuffle(shuffled)
    split = len(shuffled) // 2

    replica = RGA("halves")
    replica.apply_many(shuffled[:split])
    replica.apply_many(shuffled[split:])

    assert replica.pending_count == 0
    assert replica.text == reference


@pytest.mark.parametrize("seed", SEEDS[:10])
def test_every_replica_agrees_with_every_other(seed):
    """Pairwise agreement across replicas that each saw a different order."""
    ops, _ = generate_workload(seed)

    replicas = []
    for trial in range(6):
        rng = random.Random(seed * 977 + trial)
        shuffled = ops[:]
        rng.shuffle(shuffled)
        replica = RGA(f"peer{trial}")
        replica.apply_many(shuffled)
        replicas.append(replica)

    texts = {r.text for r in replicas}
    assert len(texts) == 1, f"replicas disagreed: {texts}"


def test_two_way_divergence_then_merge():
    """Classic offline scenario, written out explicitly rather than generated."""
    a, b = RGA("a"), RGA("b")
    setup = a.local_insert(0, "shipsy")
    b.apply_many(setup)
    assert b.text == "shipsy"

    # Both edit the same region with no knowledge of the other.
    a_ops = a.local_insert(6, " logistics")
    b_ops = b.local_insert(0, "hello ")

    a.apply_many(b_ops)
    b.apply_many(a_ops)

    assert a.text == b.text
    assert a.text == "hello shipsy logistics"


def test_concurrent_deletes_of_the_same_character():
    """Two sites deleting the same node is not a conflict; it is the same fact twice."""
    a, b = RGA("a"), RGA("b")
    setup = a.local_insert(0, "abc")
    b.apply_many(setup)

    a_del = a.local_delete(1)
    b_del = b.local_delete(1)

    a.apply_many(b_del)
    b.apply_many(a_del)

    assert a.text == b.text == "ac"


def test_insert_into_a_region_another_site_deleted():
    """Interleaving an insert with a concurrent delete of its neighbours."""
    a, b = RGA("a"), RGA("b")
    setup = a.local_insert(0, "abcdef")
    b.apply_many(setup)

    a_ops = a.local_delete(1, 3)  # remove 'bcd'
    b_ops = b.local_insert(3, "XY")  # insert inside the doomed region

    a.apply_many(b_ops)
    b.apply_many(a_ops)

    assert a.text == b.text
    # The inserted text survives; only the characters actually deleted vanish.
    assert "XY" in a.text
    assert a.text == "aXYef"
