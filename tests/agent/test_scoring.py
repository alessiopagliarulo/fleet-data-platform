from fleet.agent.scoring import bootstrap_ci, has_order_by, same_result


def test_order_insensitive_by_default():
    assert same_result([[1, "a"], [2, "b"]], [[2, "b"], [1, "a"]], ordered=False)


def test_order_matters_when_ordered():
    assert not same_result([[1], [2]], [[2], [1]], ordered=True)
    assert same_result([[1], [2]], [[1], [2]], ordered=True)


def test_numeric_tolerance_and_types():
    assert same_result([[100000.0]], [[100000.5]], ordered=False)  # within 1e-4 relative
    assert not same_result([[100000.0]], [[100100.0]], ordered=False)
    assert same_result([[3]], [[3.0]], ordered=False)
    assert same_result([[0]], [[0.0]], ordered=False)


def test_shape_mismatches_fail():
    assert not same_result([[1]], [[1], [1]], ordered=False)
    assert not same_result([[1, 2]], [[1]], ordered=False)
    assert not same_result([], [[1]], ordered=False)
    assert same_result([], [], ordered=False)


def test_duplicates_and_nulls():
    assert same_result([[1], [1], [2]], [[1], [2], [1]], ordered=False)
    assert not same_result([[1], [1], [2]], [[1], [2], [2]], ordered=False)
    assert same_result([[None, "x"]], [[None, "x "]], ordered=False)
    assert not same_result([[None]], [[0]], ordered=False)


def test_dates_compare_as_strings():
    assert same_result([["2024-01-01", 5]], [["2024-01-01", 5.0]], ordered=False)
    assert not same_result([["2024-01-01"]], [["2024-01-02"]], ordered=False)


def test_has_order_by():
    assert has_order_by("SELECT a FROM dw.fact_trip ORDER BY a")
    assert not has_order_by("SELECT a FROM dw.fact_trip")


def test_bootstrap_known_cases():
    mean, lo, hi = bootstrap_ci([1.0] * 20)
    assert (mean, lo, hi) == (1.0, 1.0, 1.0)
    mean, lo, hi = bootstrap_ci([1.0] * 50 + [0.0] * 50)
    assert mean == 0.5 and 0.38 < lo < 0.42 and 0.58 < hi < 0.62  # about 0.5 +/- 1.96 * 0.05
    assert bootstrap_ci([1.0, 0.0, 1.0]) == bootstrap_ci([1.0, 0.0, 1.0])  # fixed seed
    assert bootstrap_ci([]) == (None, None, None)
