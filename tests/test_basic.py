# tests/test_basics.py    (file name starts with test_)
import pytest

def divide(a, b):
    return a / b

def test_divide():                # function name: test_*
    assert divide(10, 2) == 5    # plain assert

def test_divide_by_zero():
    with pytest.raises(ZeroDivisionError):
        divide(1, 0)              # must raise, or test fails

# $ pytest -v
# test_basics.py::test_divide PASSED
# test_basics.py::test_divide_by_zero PASSED
