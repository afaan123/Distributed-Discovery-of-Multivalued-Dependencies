import pytest

A, B, C, D = range(4)

COLUMNS_3 = ["a", "b", "c"]
COLUMNS_4 = ["a", "b", "c", "d"]
COLUMNS_5 = ["a", "b", "c", "d", "e"]


def cleanup(columns, discovered):
    from minimality import Minimality

    return set(
        Minimality(
            all_attributes=frozenset(range(len(columns))),
            attr_names=columns,
            stats=None,
        ).cleanup(discovered)
    )


@pytest.mark.parametrize(
    "columns, discovered, expected",
    [
        (
            COLUMNS_3,
            {
                (frozenset({A}), frozenset({B})),
                (frozenset({B}), frozenset({A})),
                (frozenset({C}), frozenset({A})),
            },
            {
                (("a",), ("b",)),
                (("a",), ("c",)),
                (("b",), ("a",)),
                (("b",), ("c",)),
                (("c",), ("a",)),
                (("c",), ("b",)),
            },
        ),
        (
            COLUMNS_4,
            {
                (frozenset({A}), frozenset({B})),
                (frozenset({A}), frozenset({C, D})),
            },
            {(("a",), ("b",)), (("a",), ("c", "d"))},
        ),
        (
            COLUMNS_4,
            {
                (frozenset({A}), frozenset({B})),
                (frozenset({A, C}), frozenset({B})),
            },
            {(("a",), ("b",)), (("a",), ("c", "d"))},
        ),
        (
            COLUMNS_5,
            {
                (frozenset({A}), frozenset({B})),
                (frozenset({A}), frozenset({B, C})),
            },
            {(("a",), ("b",)), (("a",), ("c", "d", "e"))},
        ),
        (
            COLUMNS_3,
            {
                (frozenset({A, B}), frozenset({B})),
                (frozenset({A}), frozenset({B, C})),
            },
            set(),
        ),
    ],
    ids=[
        "classic",
        "complement_collapses",
        "redundant_lhs",
        "redundant_rhs",
        "trivial",
    ],
)
def test_cleanup(columns, discovered, expected):
    assert cleanup(columns, discovered) == expected


def test_dependency_basis_adds_the_missing_block():
    from minimality import Minimality

    minimality = Minimality(
        all_attributes=frozenset(range(4)),
        attr_names=COLUMNS_4,
        stats=None,
    )

    basis = minimality.build_dependency_basis(
        {(frozenset({A}), frozenset({B}))}, [0, 0]
    )

    assert basis == {frozenset({A}): [frozenset({B}), frozenset({C, D})]}
