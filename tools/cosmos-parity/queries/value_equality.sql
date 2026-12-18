# Equality and grouping of arrays and objects (#70). Cosmos compares them by
# value: deeply, numbers by value (`[1] = [1.0]`), object keys in any order.
# Ordering comparisons on them stay undefined. Run against the values dataset.

# ── GROUP BY groups arrays and objects by value ───────────────────
SELECT c.v, COUNT(1) AS n FROM c GROUP BY c.v

# ── = / != on arrays ──────────────────────────────────────────────
SELECT VALUE c.id FROM c WHERE c.v = [1]
SELECT VALUE c.id FROM c WHERE c.v != [1]
SELECT VALUE c.id FROM c WHERE c.v = [1.0]
SELECT VALUE c.id FROM c WHERE c.v = []
SELECT VALUE c.id FROM c WHERE c.v = [[1], {'a': 1}]

# ── = / != on objects (key order doesn't matter) ──────────────────
SELECT VALUE c.id FROM c WHERE c.v = {'a': 1}
SELECT VALUE c.id FROM c WHERE c.v != {'a': 1}
SELECT VALUE c.id FROM c WHERE c.v = {'a': 1, 'b': 2}
SELECT VALUE c.id FROM c WHERE c.v = {'b': 2, 'a': 1}
SELECT VALUE c.id FROM c WHERE c.v = [{'a': 1, 'b': 2}]
SELECT VALUE c.id FROM c WHERE c.v = {}
SELECT VALUE c.id FROM c WHERE c.v = c.v

# ── Constant comparisons ──────────────────────────────────────────
SELECT VALUE [1] = [1]
SELECT VALUE [1] = [1.0]
SELECT VALUE [1] = [2]
SELECT VALUE [1] != [2]
SELECT VALUE {'a': 1} = {'a': 1}
SELECT VALUE {'a': 1, 'b': 2} = {'b': 2, 'a': 1}
SELECT VALUE {'a': 1} = {'a': 2}
SELECT VALUE {'a': 1} != {'a': 2}
SELECT VALUE [1] = 1
SELECT VALUE [1] != 1
SELECT VALUE [1] = {'a': 1}

# ── Ordering comparisons on arrays stay undefined ─────────────────
SELECT VALUE [1] < [2]
SELECT VALUE c.id FROM c WHERE c.v < [2]
