"""The gateway refunds source: one line per refund (Source 4).

A refund gives money back on a settled payment, in full or in part. Each row of
the refunds table is one line: the ordinary refunds and the refunds triggered
by early alerts (`reason = dispute_alert`) alike, since task 29 saves them in
one table (decision A1 of task 21). The file's `event_ts` is the refund's time.
The table's merchant, batch and settlement date are not written: the gateway
doesn't send them, and the settlement files carry the settlement.
"""

from collections.abc import Mapping

from pyspark.sql.types import DataType

from corvella.generator.business_rules.refunds import REFUND_COLUMN_TYPES
from corvella.generator.sources.gateway_source import EVENT_TIME_COLUMN, GatewaySource

REFUND_INPUT_COLUMNS = {
    "refund_id": "refund_id",
    "payment_id": "payment_id",
    EVENT_TIME_COLUMN: "refund_ts",
    "refund_amount": "refund_amount",
    "reason": "reason",
}
"""The SRC-4.1 columns, in the spec's order, with the refunds column of each."""


class GatewayRefundsSource(GatewaySource):
    """Writes the gateway refund files from the refunds.

    Example:
        refunds_source = factory.create("gateway_refunds")
        source_table = refunds_source.build_source_table({"refunds": refunds})
    """

    SOURCE_NAME = "gateway_refunds"
    ID_COLUMN = "refund_id"

    @property
    def input_columns(self) -> Mapping[str, str]:
        """The SRC-4.1 columns; `event_ts` is read from `refund_ts`."""
        return REFUND_INPUT_COLUMNS

    @property
    def spec_run_volume_rows(self) -> int:
        """SRC-V.1: about 100,000 refunds over the spec's 24 months."""
        return 100_000

    @property
    def input_entities(self) -> tuple[str, ...]:
        """The source reads the refunds, ordinary and alert refunds together."""
        return ("refunds",)

    @property
    def input_column_types(self) -> Mapping[str, DataType]:
        """The refunds table's columns with their types."""
        return REFUND_COLUMN_TYPES
