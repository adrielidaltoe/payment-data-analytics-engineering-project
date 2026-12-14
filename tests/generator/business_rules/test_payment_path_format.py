from corvella.generator.business_rules.payment_path_format import (
    CAPTURE_COLUMN_TYPES,
    HIDDEN_PATH_COLUMNS,
    PATH_COLUMN_TYPES,
    PAYMENT_PATH_COLUMN_TYPES,
    SETTLEMENT_COLUMN_TYPES,
    VOID_COLUMN_TYPES,
)
from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES


class TestPaymentPathColumnTypes:
    """Tests of PAYMENT_PATH_COLUMN_TYPES: the columns once every step has run."""

    def test_payment_path_column_types_payments_then_steps(self) -> None:
        """The payments columns, then the path, capture, void and settlement
        columns, in order, without the hidden ones."""
        expected_columns = [
            *PAYMENT_COLUMN_TYPES,
            *PATH_COLUMN_TYPES,
            *(
                column_name
                for column_name in CAPTURE_COLUMN_TYPES
                if column_name not in HIDDEN_PATH_COLUMNS
            ),
            *VOID_COLUMN_TYPES,
            *SETTLEMENT_COLUMN_TYPES,
        ]
        assert list(PAYMENT_PATH_COLUMN_TYPES) == expected_columns
        assert set(HIDDEN_PATH_COLUMNS) <= set(CAPTURE_COLUMN_TYPES)
