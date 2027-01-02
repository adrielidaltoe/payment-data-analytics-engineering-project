import csv
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from corvella.generator.core.calendar import BusinessCalendar
from corvella.generator.core.count_report import CountReport, build_exact_count_check
from corvella.generator.data_quality_checks import (
    DataQualityChecker,
    SourceFiles,
    SourceLayout,
    get_source_layouts,
)
from corvella.generator.scenario import GenerationScenario

if TYPE_CHECKING:
    from tests.generator.conftest import CompletedRun

FINDERS = (
    "find_repeated_ids",
    "find_malformed_ids",
    "find_malformed_times",
    "find_unresolved_references",
    "find_window_end_references",
    "find_exposed_card_numbers",
    "find_malformed_amounts",
    "find_wrong_response_codes",
    "find_broken_payment_paths",
    "find_misplaced_files",
)

CSV_SOURCES = ("merchant_balances", "settlement_files")

REFERENCE_CODE = "2469216627800000000001"
SALE_REFERENCE = f"{REFERENCE_CODE}1"
OTHER_REFERENCE = f"{REFERENCE_CODE}9"


@dataclass(frozen=True)
class FileRow:
    """One row of a hand-made file.

    Attributes:
        arrival: The arrival time in the file's name, such as `20261005T16`.
        values: The row, by column.
        folder_date: The folder's date, if not the arrival's.
    """

    arrival: str
    values: Mapping[str, Any]
    folder_date: str | None = None


def make_authorization(number: int, **changes: str | None) -> FileRow:
    """Make an approved authorization of $100.00 on Monday 5 October 2026."""
    values = {
        "authorization_id": f"auth_{number:010d}",
        "payment_id": f"pay_{number:010d}",
        "merchant_id": "mer_00001",
        "event_ts": "2026-10-05T15:00:00Z",
        "amount": "100.00",
        "card_bin": "411111",
        "card_last4": "4242",
        "risk_score": "0.1200",
        "status": "approved",
        "response_code": "00",
        "decline_source": None,
        "auth_code": "834201",
    }
    return FileRow("20261005T16", values | changes)


def make_capture(number: int) -> FileRow:
    """Make the full capture of a payment."""
    values = {
        "capture_id": f"cap_{number:010d}",
        "payment_id": f"pay_{number:010d}",
        "authorization_id": f"auth_{number:010d}",
        "event_ts": "2026-10-05T15:00:00Z",
        "captured_amount": "100.00",
        "batch_id": "bat_20261005_00001",
    }
    return FileRow("20261005T16", values)


def make_void(number: int, capture_id: str | None) -> FileRow:
    """Make the void of a payment."""
    values = {
        "void_id": f"void_{number:010d}",
        "payment_id": f"pay_{number:010d}",
        "authorization_id": f"auth_{number:010d}",
        "capture_id": capture_id,
        "event_ts": "2026-10-05T17:30:00Z",
        "void_amount": "100.00",
    }
    return FileRow("20261005T18", values)


def make_settlement_line(line_number: int, transaction_type: str) -> FileRow:
    """Make a settlement line of payment 1."""
    values = {
        "file_name": "acq_settlement_20261006.csv",
        "line_number": str(line_number),
        "settlement_date": "2026-10-06",
        "acquirer_reference": SALE_REFERENCE,
        "payment_id": "pay_0000000001",
        "transaction_type": transaction_type,
        "gross_amount": "100.00",
    }
    return FileRow("20261006T10", values)


def make_valid_history() -> dict[str, list[FileRow]]:
    """Make a history that breaks no rule.

    Payment 1 settles, is refunded in part, gets an alert and a dispute; 2 is
    voided after capture; 3 before; 4 is blocked by the risk engine; 5 is
    declined by the issuer.
    """
    blocked = {
        "status": "declined",
        "decline_source": "risk_engine",
        "risk_score": "0.8500",
        "response_code": None,
        "auth_code": None,
    }
    declined = {
        "status": "declined",
        "decline_source": "issuer",
        "response_code": "51",
        "auth_code": None,
    }
    return {
        "gateway_authorizations": [
            make_authorization(1),
            make_authorization(2),
            make_authorization(3),
            make_authorization(4, **blocked),
            make_authorization(5, **declined),
        ],
        "gateway_captures": [make_capture(1), make_capture(2)],
        "gateway_voids": [make_void(2, "cap_0000000002"), make_void(3, None)],
        "gateway_refunds": [
            FileRow(
                "20261008T16",
                {
                    "refund_id": "ref_0000000001",
                    "payment_id": "pay_0000000001",
                    "event_ts": "2026-10-08T15:00:00Z",
                    "refund_amount": "40.00",
                },
            )
        ],
        "settlement_files": [
            make_settlement_line(1, "sale"),
            make_settlement_line(2, "refund"),
        ],
        "dispute_notifications": [
            FileRow(
                "20261012T14",
                {
                    "notification_id": "ntf_0000000001",
                    "dispute_id": "dsp_0000000001",
                    "acquirer_reference": SALE_REFERENCE,
                    "notification_type": "chargeback_opened",
                    "amount": "100.00",
                    "received_ts": "2026-10-12T14:00:00Z",
                },
            )
        ],
        "early_alerts": [
            FileRow(
                "20261009T14",
                {
                    "alert_event_id": "ale_0000000001",
                    "alert_id": "alr_0000000001",
                    "acquirer_reference": SALE_REFERENCE,
                    "alert_type": "alert_received",
                    "amount": "100.00",
                    "alert_ts": "2026-10-09T14:00:00Z",
                },
            )
        ],
        "case_actions": [
            FileRow(
                "20261012T15",
                {
                    "action_id": "act_0000000001",
                    "dispute_id": "dsp_0000000001",
                    "action_ts": "2026-10-12T14:20:00Z",
                    "actor": "system",
                },
            )
        ],
        "merchants": [
            FileRow(
                "20260801T05",
                {
                    "merchant_id": "mer_00001",
                    "legal_name": "Northwind Apparel LLC",
                    "account_manager_id": "acm_014",
                    "updated_at": "2026-07-01T15:00:00Z",
                },
            )
        ],
        "merchant_balances": [
            FileRow(
                "20261007T06",
                {
                    "balance_date": "2026-10-06",
                    "merchant_id": "mer_00001",
                    "available_balance": "-12.50",
                    "reserve_balance": "0.00",
                    "written_off_amount": "0.00",
                },
            )
        ],
    }


def get_file_prefix(source_name: str) -> str:
    """Get the start of a source's file names, as the generator writes them."""
    return "settlement" if source_name == "settlement_files" else source_name


def read_source_files(
    spark: SparkSession, folder: Path, history: Mapping[str, Sequence[FileRow]]
) -> SourceFiles:
    """Write a history, and return its reader.

    The hand-made rows have only the columns the checks read, so the layouts
    have the valid history's columns, not the spec's.
    """
    layouts = {
        source_name: SourceLayout(
            get_file_prefix(source_name),
            "csv" if source_name in CSV_SOURCES else "json",
            tuple(rows[0].values),
        )
        for source_name, rows in make_valid_history().items()
    }
    return SourceFiles(spark, write_history(folder, history), layouts)


def write_history(folder: Path, history: Mapping[str, Sequence[FileRow]]) -> Path:
    """Write the rows of each source into its files, as the generator lays them out."""
    for source_name, rows in history.items():
        rows_by_file: dict[Path, list[Mapping[str, Any]]] = {}
        for row in rows:
            arrival_date = (
                row.folder_date
                or f"{row.arrival[:4]}-{row.arrival[4:6]}-{row.arrival[6:8]}"
            )
            extension = "csv" if source_name in CSV_SOURCES else "json"
            file_path = (
                folder
                / source_name
                / f"arrival_date={arrival_date}"
                / f"{get_file_prefix(source_name)}_{row.arrival}.{extension}"
            )
            rows_by_file.setdefault(file_path, []).append(row.values)
        for file_path, file_rows in rows_by_file.items():
            file_path.parent.mkdir(parents=True, exist_ok=True)
            with file_path.open("w", newline="", encoding="utf-8") as history_file:
                if file_path.suffix == ".json":
                    history_file.writelines(f"{json.dumps(row)}\n" for row in file_rows)
                    continue
                writer = csv.DictWriter(history_file, list(file_rows[0]))
                writer.writeheader()
                writer.writerows(file_rows)
    return folder


@dataclass(frozen=True)
class Defect:
    """One change to the valid history, and what the checks must find.

    Attributes:
        finder: The method that must find it.
        source_name: The source changed.
        changes: The values changed, by column.
        expected: The check names and records the method must return, no others.
        row_index: The row changed, or copied.
        is_added: Whether the changed row is added, leaving the original.
        arrival: The changed row's arrival, if not the original's.
        folder_date: The changed row's folder, if not its arrival date's.
    """

    finder: str
    source_name: str
    changes: Mapping[str, Any]
    expected: Mapping[str, str]
    row_index: int = 0
    is_added: bool = False
    arrival: str | None = None
    folder_date: str | None = None

    def apply(self, history: dict[str, list[FileRow]]) -> None:
        """Change the history in place."""
        original = history[self.source_name][self.row_index]
        changed = replace(
            original,
            values={**original.values, **self.changes},
            arrival=self.arrival or original.arrival,
            folder_date=self.folder_date,
        )
        if self.is_added:
            history[self.source_name].append(changed)
            return
        history[self.source_name][self.row_index] = changed


@dataclass(frozen=True)
class AddedRow(Defect):
    """A defect that adds a changed copy of a row."""

    is_added: bool = field(default=True)


PAYMENT_9 = {"payment_id": "pay_0000000009"}

DEFECTS = {
    "id_used_twice": AddedRow(
        "find_repeated_ids",
        "case_actions",
        {},
        {"repeated row IDs": "case_actions act_0000000001"},
        arrival="20261012T16",
    ),
    "resent_with_other_content": AddedRow(
        "find_repeated_ids",
        "gateway_refunds",
        {"refund_amount": "41.00"},
        {"repeated row IDs": "gateway_refunds ref_0000000001"},
        arrival="20261008T17",
    ),
    "resent_in_same_file": AddedRow(
        "find_repeated_ids",
        "gateway_refunds",
        {},
        {"repeated row IDs": "gateway_refunds ref_0000000001"},
    ),
    "reference_on_two_sales": AddedRow(
        "find_repeated_ids",
        "settlement_files",
        {"line_number": "3", **PAYMENT_9},
        {"acquirer references on two sales": SALE_REFERENCE},
    ),
    "payment_settled_twice": AddedRow(
        "find_repeated_ids",
        "settlement_files",
        {"line_number": "3", "acquirer_reference": OTHER_REFERENCE},
        {"payments settled twice": "pay_0000000001"},
    ),
    "dispute_opened_twice": AddedRow(
        "find_repeated_ids",
        "dispute_notifications",
        {"notification_id": "ntf_0000000009"},
        {"disputes opened twice": "dsp_0000000001"},
    ),
    "alert_received_twice": AddedRow(
        "find_repeated_ids",
        "early_alerts",
        {"alert_event_id": "ale_0000000009"},
        {"alerts received twice": "alr_0000000001"},
    ),
    "code_with_a_vowel": Defect(
        "find_malformed_ids",
        "gateway_refunds",
        {"refund_id": "ref_000000000E"},
        {"malformed IDs": "gateway_refunds ref_000000000E refund_id"},
    ),
    "merchant_number_too_short": Defect(
        "find_malformed_ids",
        "gateway_authorizations",
        {"merchant_id": "mer_0001"},
        {"malformed IDs": "gateway_authorizations auth_0000000001 merchant_id"},
    ),
    "id_missing": Defect(
        "find_malformed_ids",
        "case_actions",
        {"dispute_id": None},
        {"malformed IDs": "case_actions act_0000000001 dispute_id"},
    ),
    "time_missing": Defect(
        "find_malformed_times",
        "gateway_captures",
        {"event_ts": None},
        {"empty or malformed times": "gateway_captures cap_0000000001 event_ts"},
    ),
    "time_without_z": Defect(
        "find_malformed_times",
        "early_alerts",
        {"alert_ts": "2026-10-09 14:00:00"},
        {"empty or malformed times": "early_alerts ale_0000000001 alert_ts"},
    ),
    "time_not_in_the_calendar": Defect(
        "find_malformed_times",
        "gateway_refunds",
        {"event_ts": "2026-13-08T15:00:00Z"},
        {"empty or malformed times": "gateway_refunds ref_0000000001 event_ts"},
    ),
    "capture_of_other_authorization": Defect(
        "find_unresolved_references",
        "gateway_captures",
        {"authorization_id": "auth_0000000003"},
        {"captures without their authorization": "gateway_captures cap_0000000001"},
    ),
    "void_of_other_authorization": Defect(
        "find_unresolved_references",
        "gateway_voids",
        {"authorization_id": "auth_0000000001"},
        {"voids without their authorization": "gateway_voids void_0000000002"},
    ),
    "void_of_other_payments_capture": Defect(
        "find_unresolved_references",
        "gateway_voids",
        {"capture_id": "cap_0000000001"},
        {"voids without the capture they name": "gateway_voids void_0000000002"},
    ),
    "unresolved_without_time": AddedRow(
        "find_unresolved_references",
        "gateway_captures",
        {"capture_id": "cap_0000000009", "event_ts": None, **PAYMENT_9},
        {"captures without their authorization": "gateway_captures cap_0000000009"},
    ),
    "capture_without_authorization": AddedRow(
        "find_unresolved_references",
        "gateway_captures",
        {"capture_id": "cap_0000000009", **PAYMENT_9},
        {
            "captures without their authorization": "gateway_captures cap_0000000009",
        },
    ),
    "void_without_authorization": AddedRow(
        "find_unresolved_references",
        "gateway_voids",
        {"void_id": "void_0000000009", **PAYMENT_9},
        {"voids without their authorization": "gateway_voids void_0000000009"},
        row_index=1,
    ),
    "refund_without_payment": AddedRow(
        "find_unresolved_references",
        "gateway_refunds",
        {"refund_id": "ref_0000000009", **PAYMENT_9},
        {
            "refunds without their authorization": "gateway_refunds ref_0000000009",
            "refunds without their settled sale": "gateway_refunds ref_0000000009",
        },
    ),
    "settlement_line_without_payment": AddedRow(
        "find_unresolved_references",
        "settlement_files",
        {"line_number": "3", "acquirer_reference": OTHER_REFERENCE, **PAYMENT_9},
        {
            "settlement lines without their authorization": (
                "settlement_files acq_settlement_20261006.csv 3"
            ),
            "settled sales without their capture": (
                "settlement_files acq_settlement_20261006.csv 3"
            ),
        },
    ),
    "void_of_unknown_capture": Defect(
        "find_unresolved_references",
        "gateway_voids",
        {"capture_id": "cap_0000000009"},
        {"voids without the capture they name": "gateway_voids void_0000000002"},
    ),
    "refund_line_without_refund": AddedRow(
        "find_unresolved_references",
        "settlement_files",
        {"line_number": "3", "payment_id": "pay_0000000002"},
        {
            "refund lines without their refund": (
                "settlement_files acq_settlement_20261006.csv 3"
            ),
            "refund and adjustment lines without their sale line": (
                "settlement_files acq_settlement_20261006.csv 3"
            ),
        },
        row_index=1,
    ),
    "adjustment_without_sale_line": AddedRow(
        "find_unresolved_references",
        "settlement_files",
        {
            "line_number": "3",
            "transaction_type": "adjustment",
            "acquirer_reference": OTHER_REFERENCE,
        },
        {
            "refund and adjustment lines without their sale line": (
                "settlement_files acq_settlement_20261006.csv 3"
            )
        },
    ),
    "alert_without_sale": Defect(
        "find_unresolved_references",
        "early_alerts",
        {"acquirer_reference": OTHER_REFERENCE},
        {"alerts without their sale line": "early_alerts ale_0000000001"},
    ),
    "action_without_dispute": Defect(
        "find_unresolved_references",
        "case_actions",
        {"dispute_id": "dsp_0000000009"},
        {"case actions without their dispute": "case_actions act_0000000001"},
    ),
    "authorization_without_merchant": Defect(
        "find_unresolved_references",
        "gateway_authorizations",
        {"merchant_id": "mer_00009"},
        {
            "authorizations without their merchant": (
                "gateway_authorizations auth_0000000001"
            )
        },
    ),
    "balance_without_merchant": Defect(
        "find_unresolved_references",
        "merchant_balances",
        {"merchant_id": "mer_00009"},
        {"balances without their merchant": ("merchant_balances mer_00009 2026-10-06")},
    ),
    "dispute_without_sale": Defect(
        "find_unmatched_disputes",
        "dispute_notifications",
        {"acquirer_reference": OTHER_REFERENCE},
        {"disputes without a sale": "dsp_0000000001"},
    ),
    "card_bin_too_long": Defect(
        "find_exposed_card_numbers",
        "gateway_authorizations",
        {"card_bin": "41111111"},
        {"card BINs not of 6 digits": "auth_0000000001"},
    ),
    "card_ending_missing": Defect(
        "find_exposed_card_numbers",
        "gateway_authorizations",
        {"card_last4": None},
        {"card endings not of 4 digits": "auth_0000000001"},
    ),
    "card_number_in_a_name": Defect(
        "find_exposed_card_numbers",
        "merchants",
        {"legal_name": "Card 4111111111111111"},
        {
            "rows with 13 to 19 digits in a row": (
                "merchants mer_00001 2026-07-01T15:00:00Z"
            )
        },
    ),
    "amount_with_one_decimal": Defect(
        "find_malformed_amounts",
        "gateway_refunds",
        {"refund_amount": "40.5"},
        {
            "amounts without two decimals": (
                "gateway_refunds ref_0000000001 refund_amount"
            )
        },
    ),
    "amount_with_three_decimals": Defect(
        "find_malformed_amounts",
        "merchant_balances",
        {"reserve_balance": "0.000"},
        {
            "amounts without two decimals": (
                "merchant_balances mer_00001 2026-10-06 reserve_balance"
            )
        },
    ),
    "amount_missing": Defect(
        "find_malformed_amounts",
        "gateway_captures",
        {"captured_amount": None},
        {
            "amounts without two decimals": (
                "gateway_captures cap_0000000001 captured_amount"
            )
        },
    ),
    "amount_written_as_number": Defect(
        "find_malformed_amounts",
        "gateway_refunds",
        {"refund_amount": 40.25},
        {"JSON amounts written as numbers": "gateway_refunds ref_0000000001"},
    ),
    "block_approved": Defect(
        "find_wrong_response_codes",
        "gateway_authorizations",
        {"status": "approved"},
        {"risk engine blocks not declined": "auth_0000000004"},
        row_index=3,
    ),
    "high_score_not_blocked": Defect(
        "find_wrong_response_codes",
        "gateway_authorizations",
        {"risk_score": "0.8500"},
        {"blocks that don't fit the risk score": "auth_0000000001"},
    ),
    "low_score_blocked": Defect(
        "find_wrong_response_codes",
        "gateway_authorizations",
        {"risk_score": "0.8499"},
        {"blocks that don't fit the risk score": "auth_0000000004"},
        row_index=3,
    ),
    "block_with_response_code": Defect(
        "find_wrong_response_codes",
        "gateway_authorizations",
        {"response_code": "05"},
        {"risk engine blocks with a code": "auth_0000000004"},
        row_index=3,
    ),
    "block_with_approval_code": Defect(
        "find_wrong_response_codes",
        "gateway_authorizations",
        {"auth_code": "834201"},
        {"risk engine blocks with a code": "auth_0000000004"},
        row_index=3,
    ),
    "decline_without_response_code": Defect(
        "find_wrong_response_codes",
        "gateway_authorizations",
        {"response_code": None},
        {"issuer answers without a response code": "auth_0000000005"},
        row_index=4,
    ),
    "two_authorizations": AddedRow(
        "find_broken_payment_paths",
        "gateway_authorizations",
        {"authorization_id": "auth_0000000009"},
        {"payments with two authorizations": "pay_0000000001"},
    ),
    "two_captures": AddedRow(
        "find_broken_payment_paths",
        "gateway_captures",
        {"capture_id": "cap_0000000009"},
        {"payments with two captures": "pay_0000000001"},
    ),
    "two_voids": AddedRow(
        "find_broken_payment_paths",
        "gateway_voids",
        {"void_id": "void_0000000009"},
        {"payments with two voids": "pay_0000000003"},
        row_index=1,
    ),
    "capture_after_decline": AddedRow(
        "find_broken_payment_paths",
        "gateway_captures",
        {"capture_id": "cap_0000000009", "payment_id": "pay_0000000005"},
        {"declined payments with later events": "pay_0000000005"},
    ),
    "voided_payment_settled": AddedRow(
        "find_broken_payment_paths",
        "settlement_files",
        {"line_number": "3", "payment_id": "pay_0000000003"},
        {"voided payments settled or refunded": "pay_0000000003"},
    ),
    "void_without_its_capture_id": Defect(
        "find_broken_payment_paths",
        "gateway_voids",
        {"capture_id": None},
        {"voids that miss their payment's capture": "void_0000000002"},
    ),
    "partial_void": Defect(
        "find_broken_payment_paths",
        "gateway_voids",
        {"void_amount": "99.99"},
        {"voids not for the full amount": "void_0000000002"},
    ),
    "partial_void_before_capture": Defect(
        "find_broken_payment_paths",
        "gateway_voids",
        {"void_amount": "99.99"},
        {"voids not for the full amount": "void_0000000003"},
        row_index=1,
    ),
    "void_at_batch_close": Defect(
        "find_broken_payment_paths",
        "gateway_voids",
        {"event_ts": "2026-10-06T03:00:00Z"},
        {"voids after the batch was sent": "void_0000000002"},
    ),
    "refund_on_settlement_date": Defect(
        "find_broken_payment_paths",
        "gateway_refunds",
        {"event_ts": "2026-10-06T15:00:00Z"},
        {"refunds not after settlement": "ref_0000000001"},
    ),
    "refunds_above_capture": AddedRow(
        "find_broken_payment_paths",
        "gateway_refunds",
        {"refund_id": "ref_0000000009", "refund_amount": "60.01"},
        {"payments refunded above their capture": "pay_0000000001"},
    ),
    "file_in_other_folder": Defect(
        "find_misplaced_files",
        "gateway_refunds",
        {},
        {
            "files not in their arrival date's folder": (
                "gateway_refunds/arrival_date=2026-10-09/gateway_refunds_20261008T16.json"
            )
        },
        folder_date="2026-10-09",
    ),
    "file_after_end_date": Defect(
        "find_misplaced_files",
        "gateway_refunds",
        {},
        {
            "files that arrive outside the run": (
                "gateway_refunds/arrival_date=2026-11-01/gateway_refunds_20261101T00.json"
            ),
        },
        arrival="20261101T00",
    ),
    "file_before_warm_up": Defect(
        "find_misplaced_files",
        "merchants",
        {},
        {
            "files that arrive outside the run": (
                "merchants/arrival_date=2026-07-31/merchants_20260731T05.json"
            ),
        },
        arrival="20260731T05",
    ),
}


def list_broken_rows(broken_rows: DataFrame) -> list[tuple[str, str]]:
    """List the broken rows as check name and record, sorted."""
    return sorted((row.check_name, row.record_id) for row in broken_rows.collect())


@pytest.mark.end_to_end
class TestGeneratedHistory:
    """The checks on the files of the tiny scenario's full run."""

    @pytest.mark.parametrize("finder", FINDERS)
    def test_find_broken_rows_whole_history_none(
        self,
        spark: SparkSession,
        completed_run: "CompletedRun",
        tiny_scenario: GenerationScenario,
        finder: str,
    ) -> None:
        """SRC-C.12, SRC-T.1, SRC-C.5, SRC-C.7, SRC-C.8, SRC-1.3, SRC-G.1, SRC-G.3,
        SRC-2.2, SRC-3.4, SRC-3.5, SRC-4.2, SRC-4.4, SRC-F.3, SRC-C.1: the generated files
        break no rule, not even at the window's end."""
        layouts = get_source_layouts(tiny_scenario, BusinessCalendar(spark))
        checker = DataQualityChecker(
            SourceFiles(spark, completed_run.source_history_folder, layouts),
            tiny_scenario,
        )

        assert list_broken_rows(getattr(checker, finder)()) == []

    def test_run_twice_same_files(self, completed_run: "CompletedRun") -> None:
        """SRC-C.4: a second full run writes byte-identical files."""
        completed_run.generation_run.run()

        assert completed_run.digest_files() == completed_run.file_digests


class TestDataQualityChecker:
    """Tests of DataQualityChecker on a small hand-made history."""

    @staticmethod
    def make_checker(
        spark: SparkSession,
        folder: Path,
        scenario: GenerationScenario,
        *defects: Defect,
    ) -> DataQualityChecker:
        """Write the valid history with some defects, and return its checker."""
        history = make_valid_history()
        for defect in defects:
            defect.apply(history)
        return DataQualityChecker(read_source_files(spark, folder, history), scenario)

    @pytest.mark.parametrize("finder", [*FINDERS, "find_unmatched_disputes"])
    def test_find_broken_rows_valid_history_none(
        self,
        spark: SparkSession,
        tmp_path: Path,
        tiny_scenario: GenerationScenario,
        finder: str,
    ) -> None:
        checker = self.make_checker(spark, tmp_path, tiny_scenario)

        assert list_broken_rows(getattr(checker, finder)()) == []

    @pytest.mark.parametrize("defect", DEFECTS.values(), ids=DEFECTS.keys())
    def test_find_broken_rows_one_defect_finds_it(
        self,
        spark: SparkSession,
        tmp_path: Path,
        tiny_scenario: GenerationScenario,
        defect: Defect,
    ) -> None:
        """SRC-C.12, SRC-T.1, SRC-T.2, SRC-C.5, SRC-C.7, SRC-C.8, SRC-1.3, SRC-G.1,
        SRC-G.3, SRC-2.2, SRC-3.4, SRC-3.5, SRC-4.2, SRC-4.4, SRC-F.3, SRC-C.1: each check
        finds the row that breaks its rule, and only that row."""
        checker = self.make_checker(spark, tmp_path, tiny_scenario, defect)

        broken_rows = getattr(checker, defect.finder)()

        assert list_broken_rows(broken_rows) == sorted(defect.expected.items())

    @pytest.mark.parametrize(
        ("file_path", "text", "check_name"),
        [
            (
                "gateway_refunds/gateway_refunds_20261008T17.json",
                "{}",
                "files not in their arrival date's folder",
            ),
            (
                "gateway_refunds/arrival_date=2026-10-08/refunds_20261008T17.json",
                "",
                "files not in their arrival date's folder",
            ),
            (
                "gateway_refunds/arrival_date=2026-02-30/gateway_refunds_20260230T17.json",
                "",
                "files not in their arrival date's folder",
            ),
            (
                "gateway_refunds/arrival_date=2026-10-08/gateway_refunds_20261008T17.json",
                "",
                "files without rows",
            ),
            (
                "merchant_balances/arrival_date=2026-10-08/"
                "merchant_balances_20261008T06.csv",
                "balance_date,merchant_id,available_balance,reserve_balance,"
                "written_off_amount\n",
                "files without rows",
            ),
        ],
        ids=[
            "outside_date_folders",
            "other_name",
            "not_a_calendar_day",
            "empty_json",
            "header_only_csv",
        ],
    )
    def test_find_misplaced_files_file_spark_skips_finds_it(
        self,
        spark: SparkSession,
        tmp_path: Path,
        tiny_scenario: GenerationScenario,
        file_path: str,
        text: str,
        check_name: str,
    ) -> None:
        """SRC-F.3: a file whose rows Spark doesn't read is still reported."""
        checker = self.make_checker(spark, tmp_path, tiny_scenario)
        extra_file = tmp_path / file_path
        extra_file.parent.mkdir(exist_ok=True)
        extra_file.write_text(text, encoding="utf-8")

        assert list_broken_rows(checker.find_misplaced_files()) == [
            (check_name, file_path)
        ]

    def test_find_broken_payment_paths_approved_block_captured_finds_it(
        self, spark: SparkSession, tmp_path: Path, tiny_scenario: GenerationScenario
    ) -> None:
        """SRC-1.3, SRC-G.1: a blocked payment has no later event, whatever its status."""
        capture = AddedRow(
            "find_broken_payment_paths",
            "gateway_captures",
            {"capture_id": "cap_0000000009", "payment_id": "pay_0000000004"},
            {},
        )
        checker = self.make_checker(
            spark, tmp_path, tiny_scenario, DEFECTS["block_approved"], capture
        )

        assert list_broken_rows(checker.find_broken_payment_paths()) == [
            ("declined payments with later events", "pay_0000000004")
        ]

    def test_find_broken_payment_paths_empty_times_skipped(
        self, spark: SparkSession, tmp_path: Path, tiny_scenario: GenerationScenario
    ) -> None:
        """An empty time is reported by its own check, and doesn't stop the others."""
        empty_times = [
            Defect("find_malformed_times", source_name, {"event_ts": None}, {})
            for source_name in ("gateway_voids", "gateway_refunds")
        ]
        checker = self.make_checker(spark, tmp_path, tiny_scenario, *empty_times)

        assert list_broken_rows(checker.find_broken_payment_paths()) == []

    def test_find_repeated_ids_resent_event_allowed(
        self, spark: SparkSession, tmp_path: Path, tiny_scenario: GenerationScenario
    ) -> None:
        """SRC-T.1: the same event in a later file is a resend, not a repeated ID."""
        resend = AddedRow(
            "find_repeated_ids", "gateway_refunds", {}, {}, arrival="20261008T20"
        )
        checker = self.make_checker(spark, tmp_path, tiny_scenario, resend)

        assert list_broken_rows(checker.find_repeated_ids()) == []
        assert list_broken_rows(checker.find_broken_payment_paths()) == []

    @pytest.mark.parametrize(
        ("event_day", "is_window_end"), [("2026-10-27", False), ("2026-10-28", True)]
    )
    def test_find_unresolved_references_window_end_reported_apart(
        self,
        spark: SparkSession,
        tmp_path: Path,
        tiny_scenario: GenerationScenario,
        event_day: str,
        is_window_end: bool,
    ) -> None:
        """SRC-C.1: in the last 4 days, the missing record may arrive after the end."""
        orphan = AddedRow(
            "find_unresolved_references",
            "gateway_captures",
            {
                "capture_id": "cap_0000000009",
                "event_ts": f"{event_day}T15:00:00Z",
                **PAYMENT_9,
            },
            {},
            arrival=f"{event_day.replace('-', '')}T16",
        )
        checker = self.make_checker(spark, tmp_path, tiny_scenario, orphan)
        found = [
            ("captures without their authorization", "gateway_captures cap_0000000009")
        ]

        errors = list_broken_rows(checker.find_unresolved_references())
        window_end_rows = list_broken_rows(checker.find_window_end_references())

        assert (errors, window_end_rows) == (
            ([], found) if is_window_end else (found, [])
        )

    def test_summarize_lists_first_broken_ids(
        self, spark: SparkSession, tmp_path: Path, tiny_scenario: GenerationScenario
    ) -> None:
        checker = self.make_checker(
            spark,
            tmp_path,
            tiny_scenario,
            DEFECTS["amount_with_one_decimal"],
            DEFECTS["amount_missing"],
        )

        lines = checker.summarize().list_lines()

        assert lines[:2] == [
            "amounts without two decimals, first 2: "
            "gateway_captures cap_0000000001 captured_amount, "
            "gateway_refunds ref_0000000001 refund_amount",
            "unresolved references in the last 4 days, where the record may arrive "
            "after the window: 0",
        ]
        assert "amounts without two decimals: 2 (expected 0) OUT OF RANGE" in lines
        assert "repeated row IDs: 0 (expected 0) ok" in lines
        assert lines[-1].startswith("disputes without a sale: 0 (expected 0, range")
        assert sum("OUT OF RANGE" in line for line in lines) == 1

    def test_check_report_broken_rule_raises_error(self) -> None:
        report = CountReport(
            "data quality report",
            (),
            (
                build_exact_count_check("repeated row IDs", 0, 0),
                build_exact_count_check("malformed IDs", 3, 0),
            ),
        )

        with pytest.raises(ValueError, match=r"breaks 1 data quality checks: malformed"):
            DataQualityChecker.check_report(report)

    def test_check_report_no_broken_rule_passes(self) -> None:
        report = CountReport(
            "data quality report", (), (build_exact_count_check("malformed IDs", 0, 0),)
        )

        DataQualityChecker.check_report(report)


class TestSourceFiles:
    """Tests of SourceFiles."""

    def test_read_values_as_written(self, spark: SparkSession, tmp_path: Path) -> None:
        """Amounts keep their decimals, and an empty CSV field is null."""
        history = make_valid_history()
        balance_row = history["merchant_balances"][0]
        history["merchant_balances"][0] = replace(
            balance_row,
            values={
                **balance_row.values,
                "available_balance": None,
                "reserve_balance": "7.500",
            },
        )
        source_files = read_source_files(spark, tmp_path, history)

        [balance] = source_files.read("merchant_balances").collect()

        assert balance.asDict() == {
            "balance_date": "2026-10-06",
            "merchant_id": "mer_00001",
            "available_balance": None,
            "reserve_balance": "7.500",
            "written_off_amount": "0.00",
            "source_file": "merchant_balances_20261007T06.csv",
            "arrival_date": "2026-10-07",
        }

    def test_read_events_drops_resent_copies(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """SRC-T.1: `read` keeps both copies, `read_events` one."""
        history = make_valid_history()
        refund = history["gateway_refunds"][0]
        history["gateway_refunds"].append(replace(refund, arrival="20261008T20"))
        source_files = read_source_files(spark, tmp_path, history)

        assert source_files.read("gateway_refunds").count() == 2
        assert source_files.read_events("gateway_refunds").count() == 1

    def test_init_missing_folder_raises_error(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        with pytest.raises(ValueError, match="source_history_folder .*missing is not"):
            SourceFiles(spark, tmp_path / "missing", {})

    def test_read_source_without_files_raises_error(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        with pytest.raises(ValueError, match="'gateway_voids' has no files"):
            read_source_files(spark, tmp_path, {}).read("gateway_voids")

    @pytest.mark.parametrize("source_name", ["gateway_refunds", "merchant_balances"])
    def test_read_file_without_a_column_raises_error(
        self, spark: SparkSession, tmp_path: Path, source_name: str
    ) -> None:
        """SRC-C.10, SRC-C.11: one JSON or CSV file without a column is refused."""
        history = make_valid_history()
        row = history[source_name][0]
        column_names = list(row.values)[:-1]
        shorter_row = FileRow(
            "20261020T06", {name: row.values[name] for name in column_names}
        )
        history[source_name].append(shorter_row)
        source_files = read_source_files(spark, tmp_path, history)

        with pytest.raises(ValueError, match=rf"{source_name}_20261020T06.*columns"):
            source_files.read(source_name)

    def test_read_csv_columns_in_other_order_raises_error(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """SRC-C.11: Spark reads CSV columns by position, so their order counts."""
        history = make_valid_history()
        row = history["merchant_balances"][0]
        reordered = dict(reversed(row.values.items()))
        history["merchant_balances"][0] = replace(row, values=reordered)
        source_files = read_source_files(spark, tmp_path, history)

        with pytest.raises(ValueError, match="don't have its columns"):
            source_files.read("merchant_balances")

    def test_get_source_layouts_from_the_generators(
        self, spark: SparkSession, tiny_scenario: GenerationScenario
    ) -> None:
        layouts = get_source_layouts(tiny_scenario, BusinessCalendar(spark))

        assert len(layouts) == 10
        assert layouts["settlement_files"].file_prefix == "settlement"
        assert layouts["settlement_files"].extension == "csv"
        assert layouts["gateway_voids"].columns[:2] == ("void_id", "payment_id")
