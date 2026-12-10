from decimal import Decimal

import pytest

pytestmark = pytest.mark.integration


def test_add_and_update_decimal_keep_precision(mysql_db):
    mysql_db.execute(
        "CREATE TABLE IF NOT EXISTS decimal_values "
        "(id INT PRIMARY KEY, price DECIMAL(30, 10))"
    )
    mysql_db.execute("TRUNCATE TABLE decimal_values")

    assert mysql_db.add_smart(
        "decimal_values", {"id": 1, "price": Decimal("12345678901234567.89")}
    )
    assert mysql_db.find("SELECT price FROM decimal_values WHERE id = 1") == [
        (Decimal("12345678901234567.8900000000"),)
    ]

    assert mysql_db.update_smart("decimal_values", {"price": Decimal("0.1")}, "id = 1")
    assert mysql_db.find("SELECT price FROM decimal_values WHERE id = 1") == [
        (Decimal("0.1000000000"),)
    ]
