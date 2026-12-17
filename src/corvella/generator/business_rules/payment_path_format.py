"""The payment path format: what the four payment path steps share.

The steps run in order on the payments table, one row per payment: the path
assigner (`payment_paths.py`), then captures, voids and settlement. Each adds
its columns and checks that the columns it reads are there, with the types
below. They import this module and nothing from each other;
`payment_lifecycle.py` runs them in order.
"""

from enum import StrEnum

import pyspark.sql.functions as F
from pyspark.sql import Column
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    StringType,
    TimestampType,
)

from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES


class PaymentPath(StrEnum):
    """What happens to a payment after its authorization (SRC-G.1)."""

    DECLINED = "declined"
    """Declined at authorization: no further event."""

    EXPIRED = "expired"
    """Approved, never captured or voided: the hold lapses (SRC-1.9)."""

    VOIDED_BEFORE_CAPTURE = "voided_before_capture"
    """Approved, then voided before the capture would have happened (SRC-3.2)."""

    VOIDED_AFTER_CAPTURE = "voided_after_capture"
    """Captured, then voided before its batch was sent (SRC-3.3)."""

    CAPTURED = "captured"
    """Captured and settled."""


PATHS_WITH_CAPTURE = (PaymentPath.CAPTURED, PaymentPath.VOIDED_AFTER_CAPTURE)
"""The paths whose payment is captured."""

PATHS_WITH_VOID = (PaymentPath.VOIDED_BEFORE_CAPTURE, PaymentPath.VOIDED_AFTER_CAPTURE)
"""The paths whose payment is voided."""

CAPTURE_DUE_TS_COLUMN = "capture_due_ts"
"""Hidden: when the payment is, or would have been, captured."""

BATCH_DATE_COLUMN = "batch_date"
"""Hidden: the Eastern date of the capture's batch."""

PATH_COLUMN_TYPES: dict[str, DataType] = {"path": StringType()}
"""The column the path assigner adds: a `PaymentPath` value."""

CAPTURE_COLUMN_TYPES: dict[str, DataType] = {
    "capture_id": StringType(),
    "capture_ts": TimestampType(),
    "captured_amount": DecimalType(18, 2),
    "capture_type": StringType(),
    "batch_id": StringType(),
    CAPTURE_DUE_TS_COLUMN: TimestampType(),
    BATCH_DATE_COLUMN: DateType(),
}
"""The columns the capture step adds, in order, the hidden ones last.

`capture_due_ts` is set on the paths with a capture and on
`voided_before_capture`; the others only on the paths with a capture.
"""

VOID_COLUMN_TYPES: dict[str, DataType] = {
    "void_id": StringType(),
    "void_ts": TimestampType(),
    "void_amount": DecimalType(18, 2),
    "void_reason": StringType(),
}
"""The columns the void step adds, in order, set on the paths with a void."""

SETTLEMENT_COLUMN_TYPES: dict[str, DataType] = {
    "settlement_date": DateType(),
    "acquirer_reference": StringType(),
    "interchange_fee": DecimalType(18, 2),
    "network_fee": DecimalType(18, 2),
    "acquirer_fee": DecimalType(18, 2),
    "net_amount": DecimalType(18, 2),
}
"""The columns the settlement step adds, in order, set on the `captured` path."""

HIDDEN_PATH_COLUMNS = (CAPTURE_DUE_TS_COLUMN, BATCH_DATE_COLUMN)
"""Columns the steps pass on to each other, dropped once settlement has run."""

PAYMENT_PATH_COLUMN_TYPES: dict[str, DataType] = {
    **PAYMENT_COLUMN_TYPES,
    **PATH_COLUMN_TYPES,
    **{
        column_name: column_type
        for column_name, column_type in CAPTURE_COLUMN_TYPES.items()
        if column_name not in HIDDEN_PATH_COLUMNS
    },
    **VOID_COLUMN_TYPES,
    **SETTLEMENT_COLUMN_TYPES,
}
"""The columns of the payments table once every step has run, in order."""

BATCH_CLOSE_SECONDS = 23 * 60 * 60
"""When each day's capture batch closes and is sent: 23:00 US Eastern (SRC-G.3)."""


def is_settled_payment() -> Column:
    """Check whether a payment settled: on the `captured` path, with a date.

    For the steps that read the finished payments table, such as refunds and
    alerts; settlement itself, which adds `settlement_date`, checks the path
    alone.

    Returns:
        A `boolean` column expression, null when `path` is null.
    """
    return (F.col("path") == PaymentPath.CAPTURED) & F.col("settlement_date").isNotNull()
