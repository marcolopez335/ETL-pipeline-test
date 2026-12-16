import time
from datetime import datetime
import polars as pl
from schemas.datatypes import EXPECTED_DTYPES_EPICS
# get_logger comes via shared so this module stays importable (and testable)
# without the proprietary `csm_commonlib` package
from conversion.shared import (
    OUTPUT_DIR, drop_todays_history, get_cache_path, get_logger, run_query, clean_dtypes, update_history,
    union_data, export_csv, export_hyper, get_csv_path, log_dataframe_summary,
    publish_hyper, fill_missing_snapshots, history_fetch_plan, parallel_fetch, date_expr,
)
from conversion.console import (
    print_header, step_spinner, print_pipeline_complete,
)
from conversion.burnup_table import build_burnup

logger = get_logger(__name__)

SPRINT_PARTITION = ["SNAPSHOT_DATE", "PROGRAM_INCREMENT"]

# Sprint version parsing constants
# IP (Innovation & Planning) is the final sprint in a PI, so it sorts last
IP_SPRINT_LABEL = "IP"
IP_SPRINT_SORT_VALUE = 99
# Anchored version at the END of SPRINT_NAME (e.g. "26.1.2" or "26.1.IP"),
# used for the min/max sprint range; the looser SPRINT_NAME_ALT_REGEX is used
# to match a sprint to its own PI.
SPRINT_VERSION_REGEX = r"(\d{2,4}\.\d+\.(?:\d+|IP))\s*$"
SPRINT_NAME_ALT_REGEX = r"(\d{2}\.\d.\w+)"
# The PI number inside a PROGRAM_INCREMENT value ("PI 26.1" -> "26.1"). The
# same "26.1" is the first PI_PREFIX_LENGTH characters of a sprint version
# ("26.1.2", "26.1.IP"), which is how a sprint is matched to its own PI.
PI_NUMBER_PATTERN = r"(\d{2}\.\d)"
PI_PREFIX_LENGTH = 4  # same prefix stories_table uses for PI_FROM_SPRINT


def _sprint_sort_key(version_col: str = "SPRINT_VERSION") -> pl.Expr:
    """Parse a sprint version ('26.1.2', '26.1.IP') into a sortable integer, or null.

    Key = year * 10000 + pi * 100 + sprint, where IP = 99.
    Example: '26.1.2' -> 260102, '26.1.IP' -> 260199. A version that does
    not parse (null, or a non-numeric part) yields null, so min/max simply
    ignore it instead of treating it as sprint 0.0.0.
    """
    version = pl.col(version_col).str.split(".")
    major = version.list.get(0, null_on_oob=True).cast(pl.Int64, strict=False) % 100
    minor = version.list.get(1, null_on_oob=True).cast(pl.Int64, strict=False)
    patch_str = version.list.get(2, null_on_oob=True)
    patch = (
        pl.when(patch_str == IP_SPRINT_LABEL)
        .then(pl.lit(IP_SPRINT_SORT_VALUE))
        .otherwise(patch_str.cast(pl.Int64, strict=False))
    )
    return major * 10000 + minor * 100 + patch


def _sort_key_to_version(col_name: str, alias: str) -> pl.Expr:
    """Convert a numeric sprint sort key back to a version string."""
    key = pl.col(col_name)
    major = (key // 10000).cast(pl.Utf8)
    minor = ((key % 10000) // 100).cast(pl.Utf8)
    patch_num = key % 100
    patch = (
        pl.when(patch_num == IP_SPRINT_SORT_VALUE)
        .then(pl.lit(IP_SPRINT_LABEL))
        .otherwise(patch_num.cast(pl.Utf8))
    )
    return (major + pl.lit(".") + minor + pl.lit(".") + patch).alias(alias)


def _compute_sprint_range(df: pl.DataFrame, partition_cols: list[str] = None) -> pl.DataFrame:
    """Extract sprint version from SPRINT_NAME and compute min/max per partition."""
    if partition_cols is None:
        partition_cols = SPRINT_PARTITION

    # Extract version pattern from end of SPRINT_NAME (e.g. "26.1.2" or "26.1.IP")
    df = df.with_columns(
        pl.col("SPRINT_NAME")
        .cast(pl.Utf8)
        .str.extract(SPRINT_VERSION_REGEX)
        .alias("SPRINT_VERSION")
    )

    # Warn if many SPRINT_VERSION values are null (regex didn't match)
    null_count = df["SPRINT_VERSION"].null_count()
    if df.height > 0:
        null_pct = null_count / df.height
        if null_pct > 0.10:
            logger.warning(
                f"SPRINT_VERSION: {null_count}/{df.height} ({null_pct:.0%}) values are null - "
                f"regex may not match SPRINT_NAME format"
            )

    # Build sortable key for proper version comparison
    df = df.with_columns(_sprint_sort_key().alias("_sprint_sort_key"))

    # Min/max per partition
    df = df.with_columns([
        pl.col("_sprint_sort_key").min().over(partition_cols).alias("_min_key"),
        pl.col("_sprint_sort_key").max().over(partition_cols).alias("_max_key"),
    ])

    # Reconstruct version strings from keys
    df = df.with_columns([
        _sort_key_to_version("_min_key", "MIN_SPRINT"),
        _sort_key_to_version("_max_key", "MAX_SPRINT"),
    ])

    # Drop temp columns
    df = df.drop(["_sprint_sort_key", "_min_key", "_max_key"])

    if df.height > 0:
        logger.info(
            f"Sprint range: {df['MIN_SPRINT'][0]} - {df['MAX_SPRINT'][0]} "
            f"({df.select(pl.col('SPRINT_VERSION').n_unique()).item()} unique sprints)"
        )

    return df


def _build_sprint_lookup(df: pl.DataFrame, partition_cols: list[str]) -> pl.DataFrame:
    """MIN_SPRINT / MAX_SPRINT plus SPRINT_NAMES per partition, one row each.

    SPRINT_NAMES lists the distinct sprint names the range was built from,
    in sprint order (unparseable names last), joined with ", " -- the raw
    input the sprint columns are derived from, visible on every epic row.
    """
    df = _compute_sprint_range(df, partition_cols=partition_cols)
    names = (
        df.filter(pl.col("SPRINT_NAME").is_not_null())
        .with_columns(_sprint_sort_key().alias("_key"))
        .sort(["_key", "SPRINT_NAME"], nulls_last=True)
        .group_by(partition_cols, maintain_order=True)
        .agg(pl.col("SPRINT_NAME").cast(pl.Utf8).unique(maintain_order=True).alias("SPRINT_NAMES"))
        .with_columns(pl.col("SPRINT_NAMES").list.join(", "))
    )
    lookup = (
        df.select(partition_cols + ["MIN_SPRINT", "MAX_SPRINT"]).unique()
        .join(names, on=partition_cols, how="left")
    )
    logger.info(f"Sprint range lookup ({partition_cols}): {lookup.height} rows")
    return lookup


def _build_current_sprint_lookup(df: pl.DataFrame, partition_cols: list[str],
                                 reference: pl.Expr) -> pl.DataFrame:
    """CURRENT_SPRINT per partition: the sprint whose BEGIN_DATE-END_DATE
    contains ``reference`` (today for the summary, the row's SNAPSHOT_DATE
    for history, so each snapshot shows the sprint that was running then).

    Sprint dates are entered by hand and can overlap on a given day, so the
    result is collapsed to exactly one sprint per partition (the latest
    version wins). One value per PI, joined on the feature's own PI, so it
    cannot fan a feature row out.

    The same hand-entered dates can also leave holes (one sprint ends
    Friday, the next begins Monday; or a sprint has no END_DATE yet). A date
    in such a hole takes the most recently started sprint of the PI instead
    of showing nothing. Null when the PI isn't running on that date (not
    started yet, or past its last END_DATE) or no sprint name parses.
    """
    needed = {"SPRINT_NAME", "BEGIN_DATE", "END_DATE"}
    if df.height == 0 or not needed <= set(df.columns):
        # Empty lookup with the partition columns' own dtypes so the join still works
        empty = df.head(0).select([c for c in partition_cols if c in df.columns])
        for c in partition_cols:
            if c not in empty.columns:
                empty = empty.with_columns(pl.Series(c, [], dtype=pl.Utf8))
        return empty.with_columns(pl.Series("CURRENT_SPRINT", [], dtype=pl.Utf8))

    sprints = df.with_columns([
        pl.col("SPRINT_NAME").cast(pl.Utf8).str.extract(SPRINT_NAME_ALT_REGEX).alias("CURRENT_SPRINT"),
        date_expr(df, "BEGIN_DATE").alias("_begin"),
        date_expr(df, "END_DATE").alias("_end"),
        reference.alias("_ref"),
    ])

    # A sprint without a usable BEGIN_DATE can never be matched to a date
    undated = sprints.filter(pl.col("SPRINT_NAME").is_not_null() & pl.col("_begin").is_null())
    if undated.height:
        examples = undated.select("SPRINT_NAME").unique().head(5).to_series().to_list()
        logger.warning(
            f"Current sprint: {undated.height} sprint row(s) have no usable BEGIN_DATE "
            f"and cannot be the current sprint, e.g. {examples}"
        )

    # _rank 0: the sprint's dates contain the reference date.
    # _rank 1: the sprint has started, but the date sits in a hole in the
    #          hand-entered dates -- between this sprint's END_DATE and the next
    #          sprint's BEGIN_DATE while the PI is still running, or the sprint
    #          has no END_DATE yet. Without this the PI showed no sprint at all
    #          on those days.
    started = pl.col("_ref") >= pl.col("_begin")
    contains = started & (pl.col("_ref") <= pl.col("_end"))
    pi_still_running = pl.col("_ref") <= pl.col("_end").max().over(partition_cols)
    in_gap = started & ~contains.fill_null(False) & (pl.col("_end").is_null() | pi_still_running)
    ranked = (
        sprints.with_columns(
            pl.when(contains).then(pl.lit(0)).when(in_gap).then(pl.lit(1)).alias("_rank")
        )
        .filter(pl.col("_rank").is_not_null() & pl.col("CURRENT_SPRINT").is_not_null())
        .with_columns([
            _sprint_sort_key("CURRENT_SPRINT").alias("_key"),
            # Overlapping sprints: latest version wins. Gap: latest started wins.
            pl.when(pl.col("_rank") == 1).then(pl.col("_begin")).alias("_gap_begin"),
        ])
    )
    overlapping = (
        ranked.filter(pl.col("_rank") == 0)
        .select(partition_cols + ["CURRENT_SPRINT"]).unique()
    )
    # keep="last" after this sort = a containing sprint if there is one, else
    # the most recently started sprint; ties broken by the latest version
    lookup = (
        ranked.sort(["_rank", "_gap_begin", "_key"], descending=[True, False, False], nulls_last=False)
        .unique(subset=partition_cols, keep="last", maintain_order=True)
    )
    collapsed = overlapping.height - lookup.filter(pl.col("_rank") == 0).height
    if collapsed:
        logger.info(
            f"Current sprint: {collapsed} overlapping sprint(s) "
            f"collapsed to the latest per partition"
        )
    gap_filled = lookup.filter(pl.col("_rank") == 1)
    if gap_filled.height:
        examples = gap_filled.select(partition_cols + ["CURRENT_SPRINT"]).head(5).rows()
        logger.info(
            f"Current sprint: {gap_filled.height} partition(s) had no sprint whose dates "
            f"contain the date (gap between sprints or missing END_DATE); used the most "
            f"recently started sprint, e.g. {examples}"
        )
    lookup = lookup.select(partition_cols + ["CURRENT_SPRINT"])
    logger.info(f"Current sprint lookup ({partition_cols}): {lookup.height} rows")
    return lookup


def _sprints_in_their_own_pi(df: pl.DataFrame) -> pl.DataFrame:
    """Drop sprint-range rows whose sprint belongs to a different PI than the row says.

    The sprint range queries pair each story's PROGRAM_INCREMENT tag with
    the sprint the story sits in. One story tagged "PI 26.1" but worked in
    sprint 26.2.1 would otherwise make 26.2.1 part of PI 26.1's range. A row
    is kept when the PI parsed from its sprint name matches the PI number in
    PROGRAM_INCREMENT, or when either side cannot be parsed (no basis to judge).
    """
    pi_from_tag = pl.col("PROGRAM_INCREMENT").cast(pl.Utf8).str.extract(PI_NUMBER_PATTERN)
    pi_from_sprint = (
        pl.col("SPRINT_NAME").cast(pl.Utf8).str.extract(SPRINT_NAME_ALT_REGEX)
        .str.slice(0, PI_PREFIX_LENGTH)
    )
    keep = pi_from_tag.is_null() | pi_from_sprint.is_null() | (pi_from_tag == pi_from_sprint)
    kept = df.filter(keep)
    dropped = df.height - kept.height
    if dropped:
        examples = (
            df.filter(~keep).select(["PROGRAM_INCREMENT", "SPRINT_NAME"]).unique().head(5).rows()
        )
        logger.warning(
            f"Sprint range: ignored {dropped} row(s) whose sprint belongs to another PI "
            f"(a story's PI tag disagrees with its sprint), e.g. {examples}"
        )
    return kept


def build_sprint_lookups(
    df_hist: pl.DataFrame, df_sum: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Build sprint range lookups from already-fetched sprint range data.

    Returns (history_lookup, summary_lookup), each carrying MIN_SPRINT,
    MAX_SPRINT, SPRINT_NAMES and CURRENT_SPRINT per PI. Only sprints that
    belong to the row's own PI take part.
    """
    # History: keyed by SNAPSHOT_DATE + PROGRAM_INCREMENT
    if "SNAPSHOT_DATE" in df_hist.columns:
        df_hist = df_hist.with_columns(date_expr(df_hist, "SNAPSHOT_DATE"))
    df_hist = _sprints_in_their_own_pi(df_hist)
    df_sum = _sprints_in_their_own_pi(df_sum)
    history_lookup = _build_sprint_lookup(df_hist, SPRINT_PARTITION).join(
        _build_current_sprint_lookup(df_hist, SPRINT_PARTITION, reference=pl.col("SNAPSHOT_DATE")),
        on=SPRINT_PARTITION, how="left",
    )

    # Summary: keyed by PROGRAM_INCREMENT only (no snapshot date)
    today = datetime.now().date()
    summary_lookup = _build_sprint_lookup(df_sum, ["PROGRAM_INCREMENT"]).join(
        _build_current_sprint_lookup(df_sum, ["PROGRAM_INCREMENT"], reference=pl.lit(today)),
        on=["PROGRAM_INCREMENT"], how="left",
    )

    return history_lookup, summary_lookup


def fetch_sprint_range(config: dict) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Fetch sprint range data and build the lookups (sequential convenience wrapper)."""
    cfg = config["epics"]
    db = config["database"]["name"]
    df_hist = run_query(cfg["sql_agile_sprint_range"], database=db, config=config)
    df_sum = run_query(cfg["sql_agile_sprint_range_summary"], database=db, config=config)
    return build_sprint_lookups(df_hist, df_sum)


def data_functions(df: pl.DataFrame, sprint_history_lookup: pl.DataFrame,
                   sprint_summary_lookup: pl.DataFrame) -> pl.DataFrame:
    """Apply all post-union transformations."""
    # LAST_UPDATED timestamp
    now = datetime.now()
    local_tz = now.astimezone().tzname()
    logger.info(f"LAST_UPDATED set to {now} (timezone: {local_tz})")

    # SNAPSHOT_DATE nulls are preserved here so build_acrp can identify summary
    # rows; they get filled in run() after ACRP is built.
    df = df.with_columns([
        pl.lit(now).alias("LAST_UPDATED"),
        pl.when(pl.col("SNAPSHOT_DATE").is_null())
          .then(pl.lit(now))
          .otherwise(pl.col("SNAPSHOT_DATE"))
          .alias("SNAPSHOT_DATE_ALT"),
    ])

    # Join sprint range: history rows match on SNAPSHOT_DATE + PROGRAM_INCREMENT,
    # summary rows (null SNAPSHOT_DATE) match on PROGRAM_INCREMENT only.
    # First try the history lookup, then fill gaps from summary lookup.
    df = df.join(sprint_history_lookup, on=SPRINT_PARTITION, how="left")
    df = df.join(sprint_summary_lookup, on=["PROGRAM_INCREMENT"], how="left", suffix="_sum")

    # Coalesce: prefer history range, fall back to summary range
    df = df.with_columns([
        pl.coalesce(["MIN_SPRINT", "MIN_SPRINT_sum"]).alias("MIN_SPRINT"),
        pl.coalesce(["MAX_SPRINT", "MAX_SPRINT_sum"]).alias("MAX_SPRINT"),
        pl.coalesce(["SPRINT_NAMES", "SPRINT_NAMES_sum"]).alias("SPRINT_NAMES"),
        pl.coalesce(["CURRENT_SPRINT", "CURRENT_SPRINT_sum"]).alias("CURRENT_SPRINT"),
    ]).drop(["MIN_SPRINT_sum", "MAX_SPRINT_sum", "SPRINT_NAMES_sum", "CURRENT_SPRINT_sum"])

    # Rename columns: SNAKE_CASE -> Title Case
    rename_map = {
        col: col.lower().replace("_", " ").title()
        for col in df.columns
    }
    df = df.rename(rename_map)

    return df


def fetch_summary_full(config: dict) -> pl.DataFrame:
    cfg = config["epics"]
    return run_query(cfg["sql_summary"], database=config["database"]["name"], config=config)


def fetch_agile(config: dict, history: bool = True) -> pl.DataFrame:
    """Fetch agile sprint data (history or summary) as a separate query."""
    cfg = config["epics"]
    sql_key = "sql_agile_history" if history else "sql_agile_summary"
    df = run_query(cfg[sql_key], database=config["database"]["name"], config=config)
    # Cast SNAPSHOT_DATE to Date to match epic data (avoids type mismatch on join)
    if "SNAPSHOT_DATE" in df.columns:
        df = df.with_columns(date_expr(df, "SNAPSHOT_DATE"))
    return df


# Agile rollup measures that are summed when the per-PI rows collapse to one
# row per feature. BEGIN_DATE takes the earliest and END_DATE the latest.
AGILE_SUM_COLUMNS = ["TOTAL_ESTIMATE", "DONE_ESTIMATE", "OPEN_ESTIMATE", "SPRINT_COUNT"]


def collapse_agile(df_agile: pl.DataFrame, feature_pi: pl.DataFrame,
                   has_snapshot: bool = True) -> pl.DataFrame:
    """Collapse the agile rollup to one row per feature (per snapshot for history).

    AgileSummary.sql / AgileHistory.sql group story points by FEATURE_ID and
    PROGRAM_INCREMENT, so a feature whose stories carry several PI tags (a
    stale tag, a story carried into the next PI, unscheduled stories with no
    PI) gets one rollup row per PI -- and joining that onto the epics fanned
    each feature out into several almost identical rows. Here the rollup is
    summed across every PI first, so every feature joins to exactly one row
    and its story points are the exact total for the feature.

    The per-PI split is kept as columns rather than rows:
    TOTAL_IN_FEATURE_PI / DONE_IN_FEATURE_PI are the points from stories in
    the feature's own PI (``FEATURE_PI``, matched on the PI number so
    "PI 26.1" and "26.1" agree), OFF_PI_ESTIMATE is everything else,
    PI_COUNT is how many distinct PIs the stories touched (1 = fully on
    plan) and STORY_PIS lists them. ``feature_pi`` is the epic frame's
    FEATURE_KEY (+ SNAPSHOT_DATE) -> FEATURE_PI lookup.
    """
    keys = ["FEATURE_ID", "SNAPSHOT_DATE"] if has_snapshot else ["FEATURE_ID"]
    if df_agile.height == 0:
        return df_agile.drop("PROGRAM_INCREMENT", strict=False)

    pi_keys = ["FEATURE_KEY", "SNAPSHOT_DATE"] if has_snapshot else ["FEATURE_KEY"]
    if "FEATURE_PI" in feature_pi.columns:
        lookup = (
            feature_pi.select(pi_keys + ["FEATURE_PI"]).unique(subset=pi_keys, keep="first")
            .rename({"FEATURE_KEY": "FEATURE_ID"})
        )
        df_agile = df_agile.join(lookup, on=keys, how="left")
    else:
        df_agile = df_agile.with_columns(pl.lit(None, dtype=pl.Utf8).alias("FEATURE_PI"))

    pi_number = lambda col: pl.col(col).cast(pl.Utf8).str.extract(PI_NUMBER_PATTERN)
    in_pi = (pi_number("PROGRAM_INCREMENT") == pi_number("FEATURE_PI")).fill_null(False)
    present = [c for c in AGILE_SUM_COLUMNS if c in df_agile.columns]

    aggs = [pl.col(c).sum().alias(c) for c in present]
    if "BEGIN_DATE" in df_agile.columns:
        aggs.append(pl.col("BEGIN_DATE").min())
    if "END_DATE" in df_agile.columns:
        aggs.append(pl.col("END_DATE").max())
    if "TOTAL_ESTIMATE" in present:
        aggs.append(pl.col("TOTAL_ESTIMATE").filter(in_pi).sum().alias("TOTAL_IN_FEATURE_PI"))
    if "DONE_ESTIMATE" in present:
        aggs.append(pl.col("DONE_ESTIMATE").filter(in_pi).sum().alias("DONE_IN_FEATURE_PI"))
    aggs += [
        pl.col("PROGRAM_INCREMENT").drop_nulls().n_unique().alias("PI_COUNT"),
        pl.col("PROGRAM_INCREMENT").cast(pl.Utf8).drop_nulls().unique().sort()
          .str.join(", ").alias("STORY_PIS"),
    ]
    out = df_agile.group_by(keys, maintain_order=True).agg(aggs)
    if "TOTAL_IN_FEATURE_PI" in out.columns:
        out = out.with_columns(
            (pl.col("TOTAL_ESTIMATE") - pl.col("TOTAL_IN_FEATURE_PI")).alias("OFF_PI_ESTIMATE")
        )

    collapsed = df_agile.height - out.height
    if collapsed:
        logger.info(
            f"Agile rollup: {df_agile.height} feature/PI rows collapsed to {out.height} "
            f"feature rows ({collapsed} extra PI rows summed in)"
        )
    return out


def join_agile(df: pl.DataFrame, df_agile: pl.DataFrame, has_snapshot: bool = True) -> pl.DataFrame:
    """Join the collapsed agile rollup onto the epics at the feature level.

    ``df_agile`` holds one row per FEATURE_ID (+ SNAPSHOT_DATE for history),
    see collapse_agile, so this is a one-to-one join -- no fan-out. The
    row's PROGRAM_INCREMENT is the feature's own PI (FEATURE_PI), which is
    also what the sprint range lookups key on.
    """
    if has_snapshot:
        df = df.join(
            df_agile,
            left_on=["FEATURE_KEY", "SNAPSHOT_DATE"],
            right_on=["FEATURE_ID", "SNAPSHOT_DATE"],
            how="left",
            suffix="_agile",
        )
    else:
        df = df.join(
            df_agile,
            left_on=["FEATURE_KEY"],
            right_on=["FEATURE_ID"],
            how="left",
            suffix="_agile",
        )
    if "FEATURE_PI" in df.columns:
        df = df.with_columns(pl.col("FEATURE_PI").alias("PROGRAM_INCREMENT"))
    elif "PROGRAM_INCREMENT" not in df.columns:
        df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias("PROGRAM_INCREMENT"))
    return df


def build_acrp(df: pl.DataFrame) -> pl.DataFrame:
    """Release range per feature from the live (null Snapshot Date) epic rows.

    ``df`` is the unioned epics frame after data_functions, so its columns
    are Title Case ("Feature Key", "Feature Fix Version", ...). The result
    keeps those names and adds "Min Target Release" / "Max Target Release",
    so EPICS_ACRP.hyper and EPICS.hyper agree on every field name.
    """
    # Diagnostic: null counts for the columns the filter cares about (one pass)
    null_snap, null_feat, null_subcap = df.select([
        pl.col("Snapshot Date").is_null().sum(),
        pl.col("Feature Key").is_null().sum(),
        pl.col("Subcapability Key").is_null().sum(),
    ]).row(0)
    logger.info(
        f"ACRP diag: total={df.height} null Snapshot Date={null_snap} "
        f"null Feature Key={null_feat} null Subcapability Key={null_subcap}"
    )

    # Filter: null snapshot date AND row is a feature or subcapability level
    filtered = df.filter(
        pl.col("Snapshot Date").is_null()
        & (pl.col("Feature Key").is_not_null() | pl.col("Subcapability Key").is_not_null())
    )

    logger.info(f"ACRP filter: {filtered.height} rows from {df.height} (null snapshot, feature/subcap)")

    # Split FEATURE_FIX_VERSION on comma into separate rows
    split = filtered.with_columns(
        pl.col("Feature Fix Version").cast(pl.Utf8).str.split(",")
    ).explode("Feature Fix Version").with_columns(
        pl.col("Feature Fix Version").str.strip_chars()
    )

    # Summarize: min and max target release per feature number
    summary = split.group_by("Feature Key").agg([
        pl.col("Feature Fix Version").min().alias("Min Target Release"),
        pl.col("Feature Fix Version").max().alias("Max Target Release"),
    ])

    # Inner join back to the split data. Column names are left as they are
    # (Title Case, like EPICS.hyper) -- no rename back to SNAKE_CASE.
    result = split.join(summary, on="Feature Key", how="inner")

    logger.info(f"ACRP result: {result.height} rows, {result['Feature Key'].n_unique()} features")
    return result


def run_update_cache(config: dict, force: bool = False):
    cfg = config["epics"]
    cache_path = get_cache_path(cfg["cache_filename"])
    print_header("Epics Cache Update (Polars)")
    logger.info("Updating epics history cache")
    with step_spinner(1, 1, "Updating history cache"):
        update_history(
            cfg["sql_history_full"], cfg["sql_history_recent"],
            cfg["key_column"], cache_path,
            config=config, force=force,
        )
    logger.info("Epics cache update complete")


def _calc_steps(publish: bool) -> int:
    return 11 if publish else 10


def run(config: dict, publish: bool = False, publish_targets: list[str] = None,
        force: bool = False, csv: bool = False) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    cfg = config["epics"]
    cache_path = get_cache_path(cfg["cache_filename"])
    hyper_path = OUTPUT_DIR / cfg["hyper_filename"]
    acrp_hyper_path = OUTPUT_DIR / cfg["acrp_hyper_filename"]
    burnup_hyper_path = OUTPUT_DIR / cfg["burnup_hyper_filename"]
    total = _calc_steps(publish)
    start = time.time()

    print_header("Epics Pipeline (Polars)")
    logger.info("Starting epics pipeline")

    with step_spinner(1, total, "Fetching epic & agile data (parallel)"):
        hist_sql, hist_kind = history_fetch_plan(
            cache_path, cfg["sql_history_full"], cfg["sql_history_recent"])
        db = config["database"]["name"]
        fetched = parallel_fetch({
            "summary": lambda: fetch_summary_full(config),
            "history": lambda: run_query(hist_sql, database=db, config=config),
            "agile_history": lambda: fetch_agile(config, history=True),
            "agile_summary": lambda: fetch_agile(config, history=False),
            "sprint_range": lambda: run_query(cfg["sql_agile_sprint_range"], database=db, config=config),
            "sprint_range_summary": lambda: run_query(cfg["sql_agile_sprint_range_summary"], database=db, config=config),
            "burnup": lambda: run_query(cfg["sql_burnup"], database=db, config=config),
        }, config=config)
        df_summary = clean_dtypes(fetched["summary"], EXPECTED_DTYPES_EPICS)
    log_dataframe_summary(df_summary, "Epics Summary")

    with step_spinner(2, total, "Updating epic history cache"):
        df_history = update_history(
            cfg["sql_history_full"], cfg["sql_history_recent"],
            cfg["key_column"], cache_path,
            config=config, force=force,
            prefetched=fetched["history"], prefetched_kind=hist_kind,
        )
        df_history = clean_dtypes(df_history, EXPECTED_DTYPES_EPICS)
    log_dataframe_summary(df_history, "Epics History")

    with step_spinner(3, total, "Filling missing snapshots"):
        df_history = fill_missing_snapshots(df_summary, df_history, cfg["key_column"], config=config)

    df_agile_history = fetched["agile_history"]
    df_agile_summary = fetched["agile_summary"]
    log_dataframe_summary(df_agile_history, "Agile History")
    log_dataframe_summary(df_agile_summary, "Agile Summary")

    with step_spinner(4, total, "Joining agile data"):
        sprint_history_lookup, sprint_summary_lookup = \
            build_sprint_lookups(fetched["sprint_range"], fetched["sprint_range_summary"])
        # Ensure SNAPSHOT_DATE is Date on both sides before joining
        df_history = df_history.with_columns(date_expr(df_history, "SNAPSHOT_DATE"))
        # One agile row per feature (per snapshot): sum the per-PI rollup rows
        # so the join cannot fan a feature out, then join on FEATURE_KEY
        df_agile_history = collapse_agile(df_agile_history, df_history, has_snapshot=True)
        df_agile_summary = collapse_agile(df_agile_summary, df_summary, has_snapshot=False)
        df_history = join_agile(df_history, df_agile_history, has_snapshot=True)
        df_summary = join_agile(df_summary, df_agile_summary, has_snapshot=False)

    with step_spinner(5, total, "Unioning & transforming"):
        df_history = drop_todays_history(df_history)
        df = union_data(df_summary, df_history)
        df = data_functions(df, sprint_history_lookup, sprint_summary_lookup)

    # Build ACRP before filling Snapshot Date nulls — its filter relies on the
    # null marker to identify summary rows.
    with step_spinner(6, total, "Building ACRP release range"):
        df_acrp = build_acrp(df)
    log_dataframe_summary(df_acrp, "Epics ACRP")

    df = df.with_columns(
        pl.col("Snapshot Date").fill_null(date_expr(df, "Last Updated"))
    )
    log_dataframe_summary(df, "Epics Final")

    with step_spinner(7, total, "Building feature burn-up"):
        df_burnup = build_burnup(fetched["burnup"])
    log_dataframe_summary(df_burnup, "Feature Burn-Up")

    suffix = " + csv" if csv else ""
    with step_spinner(8, total, "Exporting EPICS.hyper" + suffix):
        export_hyper(df, hyper_path, "Epics", config)
        if csv:
            export_csv(df, get_csv_path(f"{hyper_path.stem}.csv"))

    with step_spinner(9, total, "Exporting EPICS_ACRP.hyper" + suffix):
        export_hyper(df_acrp, acrp_hyper_path, "Epics_ACRP", config)
        if csv:
            export_csv(df_acrp, get_csv_path(f"{acrp_hyper_path.stem}.csv"))

    with step_spinner(10, total, "Exporting FEATURE_BURNUP.hyper" + suffix):
        export_hyper(df_burnup, burnup_hyper_path, "Feature_Burnup", config)
        if csv:
            export_csv(df_burnup, get_csv_path(f"{burnup_hyper_path.stem}.csv"))

    if publish:
        with step_spinner(11, total, "Publishing to Tableau"):
            publish_hyper(hyper_path, "Epics", config, targets=publish_targets,
                         datasource_name=cfg["table_id"])
            publish_hyper(acrp_hyper_path, "Epics_ACRP", config, targets=publish_targets,
                         datasource_name=cfg["acrp_table_id"])
            publish_hyper(burnup_hyper_path, "Feature_Burnup", config, targets=publish_targets,
                         datasource_name=cfg["burnup_table_id"])

    elapsed = time.time() - start
    logger.info("Epics pipeline complete")
    print_pipeline_complete("Epics", elapsed)
    return df, df_acrp, df_burnup
