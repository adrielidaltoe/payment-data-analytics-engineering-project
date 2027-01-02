# Source data — Generator Plan

How the PySpark generator that writes the source data is built, and the tasks to build it. What the generator must produce is defined in the [source data spec](spec.md); this plan only says how and in what order.

Each task is small enough to review on its own and has its own file in [tasks/](tasks), created when the task starts. Before any code is written, the file gets the task spec (the rule IDs it covers, the classes and functions with their inputs and outputs, and the tests with the cases each covers) and waits for approval. While the task runs, the file records the decisions made; at the end, its result and PR. Tick a task in the list below when it is merged.

## How it fits together

The diagram follows one generator run from its inputs to the source files. Each box names the task that builds it, so it also shows which tasks build on which. Solid arrows are data flowing; dotted arrows are a part being used by another. Task 2 (the Spark test setup) is not drawn: every task's tests run on it.

```mermaid
flowchart TD
    %% Left column: inputs, then Phase A, then Phase C (business rules, then sources).
    subgraph inputs["Inputs"]
        config[/"config/generator_runs.toml"/]
        seeds[/"1 · dbt seeds<br/>reason codes, merchant categories,<br/>policy thresholds"/]
    end

    subgraph foundations["Phase A: foundations"]
        settings["3 · read_run_settings, SeedReader"]
        scenario["4 · GenerationScenario<br/>window, scale, seed, sale months"]
        core["5 · RandomValueGenerator<br/>6 · IdFactory<br/>7 · BusinessCalendar"]
    end

    subgraph rules["Phase C: business rules (business_rules/)"]
        merchants["12–13c · merchants<br/>once, for the whole window"]
        subgraph by_sale_month["one sale month at a time"]
            payments["15–16 · payments"]
            refunds["19 · refunds"]
            alerts["20 · early alerts"]
            disputes["23–25 · disputes"]
        end
        balances["28 · balances<br/>once, after the last month"]
    end

    tables[("landing.generator_*<br/>one Delta table per entity")]

    subgraph sources["Phase C: sources (sources/), one arrival month at a time"]
        source_list["14 · merchants (S9)<br/>17 · authorizations (S1)<br/>18 · captures, voids (S2, S3)<br/>21 · refunds, early alerts (S4, S7)<br/>22 · settlement (S5)<br/>26 · dispute notifications (S6)<br/>27 · case actions (S8)<br/>28 · merchant balances (S10)"]
    end

    files[("source_history<br/>JSON Lines and CSV files<br/>in arrival_date= folders")]

    %% Right column: Phase B next to Phase A, Phase D under Phase B.
    subgraph delivery["Phase B: delivery"]
        writers["8 · file writers"]
        arrival["9 · arrival policies"]
        traps["10 · data quality traps"]
        base["11 · SourceGenerator + factory<br/>select → arrival → traps → write"]
    end

    subgraph running["Phase D: running it"]
        job["31 · generator job (Asset Bundle)"]
        orchestrator["29 · orchestrator + entry point<br/>1: business rules, by sale month<br/>2: sources, by arrival month"]
        quality["30 · data quality checks"]
    end

    config --> settings
    seeds --> settings
    settings --> scenario
    scenario --> merchants
    merchants --> payments
    payments --> refunds
    payments --> alerts
    alerts -- "alert refunds" --> refunds
    payments --> disputes
    alerts -- "expired alerts" --> disputes
    merchants & payments & refunds & disputes --> balances
    merchants & payments & refunds & alerts & disputes & balances --> tables
    tables --> source_list
    source_list --> files

    core -.-> rules
    settings -. "seed values" .-> rules
    writers & arrival & traps -.-> base
    base -.-> source_list

    job -. runs .-> orchestrator
    quality -. checks .-> files

    %% Invisible links that only place the boxes: Phase B on the row of Phase A,
    %% Phase D under Phase B. The spacer is an empty node beside the inputs, so the
    %% links don't stretch the inputs box; its link to settings holds it on the top row.
    spacer[" "]
    style spacer fill:none,stroke:none
    spacer ~~~ settings
    spacer ~~~ writers & arrival & traps
    base ~~~ job
    job ~~~ quality
    orchestrator ~~~ quality
```

## Code layout

```
src/corvella/generator/
├── __main__.py              entry point: wires everything together (python -m corvella.generator)
├── run_settings.py          read_run_settings: a run's settings from config/generator_runs.toml
├── scenario.py              GenerationScenario (frozen), SaleMonth
├── orchestrator.py          GenerationRun: full and partial runs of the business rules, then the source generators
├── table_store.py           TableStore: saves and reads the run's tables (Unity Catalog, or local folders)
├── data_quality_checks.py  DataQualityChecker: looks for rows of the written files that break a rule
├── core/
│   ├── random_value_generator.py  RandomValueGenerator: random values from a hash of (key, seed, salt)
│   ├── identifiers.py       IdFactory: prefixed IDs, capture batch IDs, acquirer references
│   ├── calendar.py          BusinessCalendar: business days, US Eastern hours, ledger day
│   ├── checks.py            Input checks shared by several modules: UTC session, order columns
│   ├── columns.py           evaluate_once, map_values, round_to_cent: column expression helpers
│   └── count_report.py      CountCheck, CountReport: actual vs expected counts for the job log
├── reference/
│   └── seed_reader.py       SeedReader: thresholds valid on a date, from the dbt seeds in dbt/seeds/
├── business_rules/          what happens in the business; nothing here is written as a file
│   ├── merchants.py         merchant population, shared merchant helpers (pick_merchants)
│   ├── merchant_timeline.py the ordinary life of a merchant: plans and changes
│   ├── merchant_drift.py    drifting merchants: drift plans, applied to the changes
│   ├── merchant_changes.py  the changes format shared by planners and builder
│   ├── merchant_versions.py MerchantVersionBuilder: any changes → SCD2 versions
│   ├── payment_volume.py    PaymentVolume: merchant sale days and payments per merchant per day
│   ├── payments.py          PaymentBuilder: each payment's authorization
│   ├── payment_path_format.py  the payment path format shared by the four steps below
│   ├── payment_paths.py     PaymentPathAssigner: the path of each payment
│   ├── captures.py          CaptureBuilder: capture and end-of-day batch
│   ├── voids.py             VoidBuilder: voids before and after capture
│   ├── settlement.py        SettlementBuilder: settlement date, acquirer reference, fees
│   ├── payment_lifecycle.py build_payment_paths: runs the four steps in order
│   ├── refunds.py           refunds of settled payments
│   ├── alerts.py            early alerts and the refunds they trigger
│   ├── dispute_probability.py  each settled sale's chance of a dispute
│   ├── disputes.py          disputed sales: when, how much, why
│   ├── case_steps.py        CaseStepScheduler: the case steps' timing shared by every round
│   ├── dispute_rounds.py    DisputeRoundBuilder: each first round's deadline, outcome and case timing
│   ├── later_rounds.py      PreArbitrationBuilder, ArbitrationBuilder: the later rounds
│   ├── dispute_round_input.py  the rounds joined to their disputes, for Sources 6 and 8 and the balances
│   └── balances.py          BalanceBuilder: the daily ledger (balance, reserve, write-offs) per merchant
├── sources/                 how each source system delivers what happened
│   ├── base.py              SourceGenerator: build_source_table (select → arrival → traps), write_files
│   ├── factory.py           SourceGeneratorFactory: source name → generator with its strategies
│   ├── gateway_delivery_shares.py   late file and resend shares of the four gateway sources
│   ├── gateway_source.py    GatewaySource: rows, renamed columns and report shared by the gateway sources
│   ├── gateway_authorizations.py    Source 1
│   ├── gateway_captures.py  Source 2
│   ├── gateway_voids.py     Source 3
│   ├── gateway_refunds.py   Source 4
│   ├── settlement.py        Source 5
│   ├── dispute_notifications.py   Source 6
│   ├── early_alerts.py      Source 7
│   ├── case_actions.py      Source 8
│   ├── merchants.py         Source 9
│   └── merchant_balances.py Source 10
├── arrival_policy.py        ArrivalPolicy and one class per delivery schedule
├── data_traps.py            DataQualityTrap and one class per trap
└── writers.py               FileWriter, JsonLinesWriter, CsvWriter

tests/generator/
├── conftest.py              local SparkSession, the small test scenario and the hand-made sale month
├── core/, reference/, business_rules/, sources/   one test file per module
└── test_data_quality_checks.py  the spec's data quality checks, on a tiny run and on planted defects
```

**Two layers.** A fact usually shows up in several sources. One payment appears in the authorization, capture and settlement files, and later in a dispute notification and the case actions. `business_rules/` decides each fact once and keeps the result as an internal table per entity (merchants, payments, refunds, alerts, disputes, balances), including hidden facts that no file shows, such as a merchant's drift factor. `sources/` only projects those tables into each source's columns and delivers them: file schedule, lateness, traps and format. Business rules live in the first layer, delivery rules in the second.

**Design patterns.**

| Pattern | Where |
| --- | --- |
| Template Method | `SourceGenerator` fixes the four delivery steps: `build_source_table` (select, arrival, traps), then `write_files` by arrival month; each source writes only how it selects its table |
| Strategy | `ArrivalPolicy`, `DataQualityTrap` and `FileWriter`, passed into each source generator; `TableStore`, passed into the run |
| Factory | `SourceGeneratorFactory`, a registry that wires each source to its strategies |

Inside the business rules, each generation rule is a `DataFrame -> DataFrame` function chained with `.transform()`, so it can be tested on a few rows. All objects work on whole DataFrames; no class or function runs per row.

**Generating month by month.** The business rules run one **sale month** at a time: payments of that month and everything that follows from them (refunds, alerts, disputes, even when they happen up to 120 days later). Merchants are generated once, for the whole window, before the first month; balances are calculated once, after the last month, from all the other tables. Each step's result is saved as a Delta table in the `landing` schema (`generator_<entity>`). A sale month needs only the merchant tables, so a partial run can rebuild some months alone, then the balances and files. The sources then write their files one **arrival month** at a time, reading those tables. A file can hold events from several sale months (a March notification batch has disputes on sales from November to March), so files are written only after all the months are generated, and each file is written exactly once.

## Tasks

**Phase A: foundations**

- [x] **[1. Seeds](tasks/01-seeds.md).** `reason_codes`, `merchant_categories` and `policy_thresholds` in `dbt/seeds/`, with a properties file giving the column types and tests. Done when `dbt seed` loads them in dev.
- [x] **[2. Spark test setup](tasks/02-spark-test-setup.md).** PySpark as a dev dependency, Java in CI, and `tests/generator/conftest.py` with a local SparkSession. Done when a trivial Spark test passes locally and in CI.
- [x] **[3. Settings and reference data](tasks/03-settings-and-reference-data.md).** Where every value the generator uses comes from. The run settings (the full run and the test run: history window, scale and seed) are read from a config file. `reference/seed_reader.py` loads the seeds and looks up a threshold valid on a date, including a new `dispute_window_days` row (120) in `policy_thresholds`. Done when tests read the real config and seed files.
- [x] **[4. Scenario](tasks/04-scenario.md).** `scenario.py`: the settings of a generator run (history window, scale, seed and dispute window), held in an object that can't be changed once created and that rejects wrong settings, such as a start date after the end date. It works out the day payments start and the months the generator runs one at a time. It reads no files: every setting is passed in. Task is considered complete when each check the scenario makes has a test for the invalid case.
- [x] **[5. Random value generator](tasks/05-random-value-generator.md).** `core/random_value_generator.py`: uniform numbers, integers in a range and weighted choices, all derived from a hash of the record's key, the seed and a salt. Done when tests show the same inputs give the same values whatever the partitioning, and the shares are close to the weights.
- [x] **[6. Identifiers](tasks/06-identifiers.md).** `core/identifiers.py`: the ID prefixes, capture batch IDs and acquirer references with their check digit. Done when tests check each format and that IDs don't collide.
- [x] **[7. Business calendar](tasks/07-business-calendar.md).** `core/calendar.py`: business days, US Eastern working hours, the ledger day, adding business days. Done when tests pass, including the daylight saving changes.

**Phase B: delivery**

- [x] **[8. File writers](tasks/08-file-writers.md).** `writers.py`: JSON Lines and CSV, file names from the arrival time, `arrival_date=` folders, amounts as strings in JSON, nulls written as the conventions say. Done when tests write and read back files in a temporary folder.
- [x] **[9. Arrival policies](tasks/09-arrival-policies.md).** `arrival_policy.py`: hourly files, business-day files, network batches and next-day files, each with its lateness rule. Done when tests check the file times and the share of late files.
- [x] **[10. Duplicate trap](tasks/10-duplicate-trap.md).** `data_traps.py`: the `DataQualityTrap` interface and `DuplicateResend` (an event sent again in a later file with the same ID). The other traps are added with their source. Done when tests check the rate and that the copy lands in a later file.
- [x] **[11. Source generator base and factory](tasks/11-source-generator-base-and-factory.md).** `sources/base.py` and `sources/factory.py`. Done when a test runs a fake source through the four delivery steps: `SourceGenerator.build_source_table()` (select, arrival, traps) then `write_files()` by arrival month.

**Phase C: business rules and sources**

- [x] **[12. Merchant population](tasks/12-merchant-population.md).** `business_rules/merchants.py`: about 1,150 merchants, segments and MCCs from the seed (read by a new `SeedReader` method for `merchant_categories`), onboarding dates over the window.
- [x] **[13. Merchant timeline](tasks/13-merchant-timeline.md).** The version history of every merchant: weekly tier reviews with the reserve following the tier, closures, segment and MCC changes, typo fixes, 2% backdated changes, and the first extract of the merchants live when payments start.
- [x] **[13b. Split the merchant timeline](tasks/13b-split-merchant-timeline.md).** No change in what is generated: task 13's planning stays in `merchant_timeline.py`, which now delivers the merchant plans and the changes; a new `merchant_versions.py` turns any changes into versions, both sides sharing the changes format in a new `merchant_changes.py`; the report moves to `core/count_report.py` and the pick to `merchants.py`, so task 13c can reuse them.
- [x] **[13c. Drifting merchants](tasks/13c-drifting-merchants.md).** The drifting merchants, picked and scheduled as in [Behaviors the generator must build in](spec.md#behaviors-the-generator-must-build-in), Risk's late tier raise, and the third of them suspended then closed, applied to the timeline's changes before the versions are built. Risk's reaction follows each merchant's planned drift, not the disputes actually generated, so merchants don't depend on disputes.
- [x] **[14. Merchants source (Source 9)](tasks/14-merchants-source.md).** Daily change extract, 05:00 UTC the next day, weekends included and no file for a day without changes; the first source written through `SourceGenerator` and the factory.
- [x] **[15. Payment volume and authorizations](tasks/15-payment-volume-and-authorizations.md).** `business_rules/payment_volume.py`: the days each merchant sells (from onboarding, not while suspended or closed) and payments per merchant per day (growth, weekly pattern, season). `business_rules/payments.py`: card data, amounts, approvals, declines and risk engine blocks.
- [x] **[16. Payment paths and settlement](tasks/16-payment-paths-and-settlement.md).** Each approved payment's path (`payment_paths.py`), its capture and batch closed at 23:00 US Eastern (`captures.py`), its void (`voids.py`), and its settlement date, acquirer reference and fees (`settlement.py`), sharing `payment_path_format.py` and run in order by `payment_lifecycle.py`.
- [x] **[17. Gateway authorizations source (Source 1)](tasks/17-gateway-authorizations-source.md).** Hourly JSON Lines files of every attempt, 0.5% late and 0.1% resent, in `gateway_authorizations.py`; the gateway shares in `gateway_delivery_shares.py`.
- [x] **[18. Gateway captures and voids sources (Sources 2 and 3)](tasks/18-gateway-captures-and-voids-sources.md).** Hourly JSON Lines files of every capture (voided after capture included) and every void, each with its own late files and resends; what the gateway sources share (row selection, column renames, report) in `GatewaySource`, built by one `build_gateway_source` in the factory.
- [x] **[19. Refunds](tasks/19-refunds.md).** `business_rules/refunds.py`: ordinary refunds after settlement, never more than the captured amount, in their own table; each refund settles with its merchant's batch of the day it's issued, through the batch date and settlement date rules shared with captures and settlement.
- [x] **[20. Early alerts](tasks/20-early-alerts.md).** `business_rules/alerts.py`: alerts on 0.09% of the settled sales without an ordinary refund, 1 to 60 days old and in the network's 6-hourly batches; the refunds they trigger (`reason = dispute_alert`), settled with their merchant's batch; and which expired alerts later become chargebacks, with their `chargeback_date` for task 23.
- [x] **[21. Gateway refunds and early alerts sources (Sources 4 and 7)](tasks/21-gateway-refunds-and-early-alerts-sources.md).** Hourly JSON Lines files of every refund, ordinary and alert refunds from one refunds table, with the gateway's late files and resends; the early alerts split into their two events (`ale_` IDs), in the network's four daily batches, never late.
- [x] **[22. Settlement source (Source 5)](tasks/22-settlement-source.md).** Sale and refund lines, plus the adjustment trap; the late file trap (SRC-T.4) is `BusinessDayFiles` from task 9, given a late share of 2%.
- [x] **[23. Disputed sales](tasks/23-disputed-sales.md).** `business_rules/disputes.py`: dispute probability (segment, tier, merchant factor, drift, portfolio trend), timing, amount and reason codes (read by a new `SeedReader` method for `reason_codes`), plus the chargebacks that follow expired alerts and the unmatched acquirer reference trap.
- [x] **[24. First round outcomes and case timing](tasks/24-first-round-outcomes.md).** `business_rules/dispute_rounds.py`: auto-accepted, accepted, expired (with where they stall) and fought, with the win rates by reason category, and the time of each step of the case; the dispute probability grows with the sale's amount.
- [x] **[25. Pre-arbitration and arbitration](tasks/25-later-rounds.md).** `business_rules/later_rounds.py`: `PreArbitrationBuilder` and `ArbitrationBuilder` on a shared `LaterRoundBuilder` (template method), from saved or cached previous rounds; the pre-arbitration case's steps, and the arbitration chance growing with the amount. `business_rules/case_steps.py`: the step timing shared with the first round.
- [x] **[25b. Checkpoint the shared test tables](tasks/25b-checkpoint-test-tables.md).** The test fixtures save their shared tables with `localCheckpoint()` instead of `cache()`: Spark keeps memory for the queries run over cached tables until the cache is cleared, and over the whole suite it outgrew the 2 GB driver (task 25, decision F). Generates the same data. Done when the suite runs in one pytest process again. Smaller case step expressions, first planned here, stay an option for later: they speed up planning but barely change the memory (see the task file).
- [x] **[26. Dispute notifications source (Source 6)](tasks/26-dispute-notifications-source.md).** Network batches on business days, with the duplicate trap.
- [x] **[27. Case actions source (Source 8)](tasks/27-case-actions-source.md).**
- [x] **[28. Merchant balances (Source 10)](tasks/28-merchant-balances.md).** `business_rules/balances.py` and its source: daily balance and reserve, disputes debited, closed merchants and written-off amounts.

**Phase D: running it**

- [x] **[29. Orchestrator and entry point](tasks/29-orchestrator-and-entry-point.md).** `orchestrator.py` and `__main__.py`: business rules by sale month into the `generator_` tables, then files by arrival month into `source_history`. Done when the test scenario runs end to end locally.
- [x] **[30. Data quality checks](tasks/30-data-quality-checks.md).** `data_quality_checks.py`: every structural check in the [spec's data quality checks](spec.md#data-quality-checks) (IDs, references, card data, payment paths, folders), run on the files. `tests/generator/test_data_quality_checks.py` runs them on the tiny end-to-end run and on a hand-made history with planted defects, and checks that a second full run writes identical files; they also run once by hand on the test scenario. The metric targets need the full history, so they are checked in task 31.
- [ ] **31. Generator job.** A job in the Asset Bundle that runs the generator on serverless compute, then a full run in dev. The data quality checks run on the full history after it is generated, and the job fails if a rule is broken. Done when that report passes, the metric targets (M1 by month, M6, the M5 watch band, the written-off amount) are within ±10%, with the results recorded in its task file, and the [rule coverage command](../../../README.md#checks) for `SRC` lists no untested rule and no unknown ID. Rules tested in another component (for example SRC-6.3, tested by the silver dbt models) are listed in its task file as pending until that component tests them.
