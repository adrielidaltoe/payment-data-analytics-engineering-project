"""The gateway voids source: one line per void (Source 3).

A void cancels a payment in full before it settles, before or after its
capture (SRC-3.2, SRC-3.3). Each voided payment in the payments table is one
line. A void before capture has a null `capture_id`. The file's `event_ts` is
the void's time and its `reason` the payments table's `void_reason`.
"""

from collections.abc import Mapping

from corvella.generator.sources.gateway_source import EVENT_TIME_COLUMN, GatewaySource

VOID_PAYMENT_COLUMNS = {
    "void_id": "void_id",
    "payment_id": "payment_id",
    "authorization_id": "authorization_id",
    "capture_id": "capture_id",
    EVENT_TIME_COLUMN: "void_ts",
    "void_amount": "void_amount",
    "reason": "void_reason",
}
"""The SRC-3.1 columns, in the spec's order, with the payments column of each."""


class GatewayVoidsSource(GatewaySource):
    """Writes the gateway void files from the payments.

    Example:
        voids_source = factory.create("gateway_voids")
        source_table = voids_source.build_source_table({"payments": payments})
    """

    SOURCE_NAME = "gateway_voids"
    ID_COLUMN = "void_id"

    @property
    def payment_columns(self) -> Mapping[str, str]:
        """The SRC-3.1 columns; `event_ts` and `reason` are renamed."""
        return VOID_PAYMENT_COLUMNS

    @property
    def spec_run_volume_rows(self) -> int:
        """SRC-V.1: about 26,000 voids over the spec's 24 months."""
        return 26_000
