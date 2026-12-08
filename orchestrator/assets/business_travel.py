from datetime import datetime
import json
from dagster_aws.pipes import PipesLambdaClient
from dagster import (
    AssetExecutionContext,
    asset,
    Failure,
    get_dagster_logger,
    Output,
    ResourceParam,
)
from dagster_aws.s3 import S3Resource
from dagster_pandera import pandera_schema_to_dagster_type
import numpy as np
import pandas as pd
import pandera as pa
from pandera.typing import Series, DateTime
import pytz
import requests
from sqlalchemy import text

from orchestrator.assets.utils import empty_dataframe_from_model, add_dhub_sync
from orchestrator.resources.postgres_io_manager import PostgreConnResources
from orchestrator.resources.datahub import DataHubResource
from orchestrator.resources.mit_warehouse import MITWHRSResource


logger = get_dagster_logger()


class TravelSpendingData(pa.DataFrameModel):
    """Validate the output data schema of travel spending asset"""

    expense_amount: Series[float] = pa.Field(description="Expense Amount")
    expense_type: Series[str] = pa.Field(description="Expense Type")
    trip_end_date: Series[DateTime] = pa.Field(description="Sent for Payment Date")
    cost_object: Series[str] = pa.Field(str_matches=r"^[0-9A-Za-z]+$", description="Cost Object ID, kept as text")
    last_update: Series[DateTime] = pa.Field(description="Date of last update")

    @pa.check("trip_end_date")
    def not_in_future(cls, dates: Series[DateTime]) -> Series[bool]:
        """Catch mistyped dates; evaluated at validation time, not import time."""
        return dates <= pd.Timestamp.now()


TRAVEL_COLUMNS = {
    "Expense Amount (reimbursement currency)": "expense_amount",
    "Expense Type": "expense_type",
    "Sent for Payment Date": "trip_end_date",
    "Org Unit 1 - Code": "cost_object",
}
MAX_DROPPED_SHARE = 0.01  # ponytail: fixed 1% tolerance; make it run config if a quarter legitimately needs more


def select_new_entries(entries: pd.DataFrame, last_entry_date: pd.Timestamp | None) -> pd.DataFrame:
    """Keep rows paid after the last loaded date, plus rows with a blank payment date.

    Blank dates are kept so clean_new_entries counts them against MAX_DROPPED_SHARE instead of
    the watermark filter dropping them silently. With no watermark (empty table) every row is new.
    """
    if last_entry_date is None:
        return entries
    dates = entries["Sent for Payment Date"]
    return entries[(dates > last_entry_date) | dates.isna()]


def clean_new_entries(new_entries: pd.DataFrame, last_entry_date: pd.Timestamp | None) -> tuple[pd.DataFrame, int]:
    """Drop rows missing required values and check no month is missing.

    Returns the renamed rows to append and the number of dropped rows. Raises Failure when more than
    MAX_DROPPED_SHARE of rows are dropped, or when a month between the last loaded month and the newest
    month has no rows (a lost quarter or a missing spill sheet). With no last loaded month (initial
    load), continuity is checked from the first incoming month.
    """
    df = new_entries[[*TRAVEL_COLUMNS, "last_update"]].rename(columns=TRAVEL_COLUMNS)
    kept = df.dropna()
    dropped = len(df) - len(kept)
    if dropped > MAX_DROPPED_SHARE * len(df):
        raise Failure(f"{dropped} of {len(df)} new travel rows are missing required values")

    months = kept["trip_end_date"].dt.to_period("M")
    start = months.min()
    if last_entry_date is not None:
        start = min(pd.Timestamp(last_entry_date).to_period("M") + 1, start)
    missing = sorted(set(pd.period_range(start, months.max(), freq="M")) - set(months))
    if missing:
        raise Failure(f"New travel data has no rows for {', '.join(map(str, missing))}")
    return kept.sort_values("trip_end_date"), dropped


def concatenate_csv(unprocessed, s3_client, src_bucket):
    """
    Open csv files to be processed, select relevant columns and rename
    return:: pandas.DataFrame

    """
    dfs = []
    for file_key in unprocessed:
        obj = s3_client.get_object(Bucket=src_bucket, Key=file_key)
        df = pd.read_csv(obj["Body"], dtype={"Org Unit 1 - Code": str})
        df["last_update"] = datetime.now()
        dfs.append(df)
    return pd.concat(dfs, ignore_index=True)


@asset(compute_kind="python", group_name="lambda")
def travel_csv_convert(context: AssetExecutionContext, lambda_pipes_client: PipesLambdaClient):
    """Convert Excel files in the mitos-landing-zone bucket to csv files using Lambda"""
    return lambda_pipes_client.run(
        context=context,
        function_name="convert-xlsx-csv-dir",
        event={"some_parameter_value": 5},
    ).get_materialize_result()


@asset(
    io_manager_key="postgres_append",
    compute_kind="python",
    group_name="raw",
    dagster_type=pandera_schema_to_dagster_type(TravelSpendingData),
    deps=[travel_csv_convert],
)
def travel_spending(
    s3: S3Resource,
    pg_engine: PostgreConnResources,
) -> Output[pd.DataFrame]:
    """Ingest travel spending data from s3 bucket and append to the travel_spending table
    Use `last_entry_date` and `last_update` to filter new entries to append
    """
    # this still works because the resource is still available on the context
    source_bucket = "mitos-landing-zone"
    target_table = "travel_spending"

    # Get last_update and last_entry_date from warehouse
    engine = pg_engine.create_engine()
    logger.info("Check last update of the travel_spending table")
    with engine.connect() as conn:
        result = conn.execute(
            text(f"SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_name = '{target_table}')")
        )
        table_exists = result.scalar()
        last_update = datetime(2020, 1, 1, tzinfo=pytz.UTC)
        last_entry_date = None  # no stored rows: initial load
        if table_exists:
            date_query = f"""
                            SELECT trip_end_date, last_update
                            FROM raw.{target_table}
                            ORDER BY trip_end_date DESC LIMIT 1"""
            result = conn.execute(text(date_query))
            row = result.fetchone()
            if row:
                trip_end_date, update_date = row
                last_update = pytz.utc.localize(update_date)
                last_entry_date = np.datetime64(pytz.utc.localize(trip_end_date).replace(tzinfo=None))
            # ponytail: one-time migration of cost_object from double precision to text; delete once prod has run it
            conn.execute(
                text(
                    f"""DO $$ BEGIN
                    IF (SELECT data_type FROM information_schema.columns
                        WHERE table_schema = 'raw' AND table_name = '{target_table}'
                        AND column_name = 'cost_object') <> 'text' THEN
                        ALTER TABLE raw.{target_table}
                            ALTER COLUMN cost_object TYPE text USING cost_object::bigint::text;
                    END IF; END $$"""
                )
            )
        conn.commit()
    # Get s3 objects and filter new entries
    s3_client = s3.get_client()
    objects = s3_client.list_objects_v2(Bucket=source_bucket)
    unprocessed = [
        obj["Key"]
        for obj in objects.get("Contents", [])
        if (obj["LastModified"] > last_update) and (obj["Key"].endswith(".csv"))
    ]

    # Concatenate and append new rows if there are new entries
    df_out, dropped = empty_dataframe_from_model(TravelSpendingData), 0
    new_entries = pd.DataFrame()
    if unprocessed:
        new_entries = concatenate_csv(unprocessed, s3_client, source_bucket)
        new_entries["Sent for Payment Date"] = pd.to_datetime(new_entries["Sent for Payment Date"])
        new_entries = select_new_entries(new_entries, last_entry_date)
    if len(new_entries) > 0:
        df_out, dropped = clean_new_entries(new_entries, last_entry_date)
        logger.info(f"Adding {len(df_out)} new entries to the travel_spending table ({dropped} dropped)")
    else:
        logger.info("No new entries found, appending no new entries to the travel_spending table")
    return Output(df_out, metadata={"New entry count": len(df_out), "Dropped rows": dropped})


@asset(
    io_manager_key="postgres_replace",
    compute_kind="python",
    group_name="raw",
)
def expense_emission_mapper(dhub: ResourceParam[DataHubResource]):
    """This asset ingest the expense_type_to_emissions.json from the Data Hub"""
    project_id = dhub.get_project_id("Scope3 Business Travel")
    logger.info(f"Found project id: {project_id}!")
    download_links = dhub.search_files_from_project(project_id, "expense_type_to_emissions.json")
    if download_links is None:
        logger.info("No download links found!")
        return pd.DataFrame()
    response = requests.get(download_links[0], timeout=10)
    if response.status_code == 200:
        payload = json.loads(response.text)
    mapper = {v: key for key, value in payload.items() for v in value}
    df = pd.DataFrame(list(mapper.items()), columns=["expense_type", "emission_category"])
    return df


@asset(
    io_manager_key="postgres_replace",
    compute_kind="python",
    group_name="raw",
)
def all_scope_summary(dhub: ResourceParam[DataHubResource]):
    """This asset ingest the all_scope summary data from the Data Hub"""
    project_id = dhub.get_project_id("Scope3 Business Travel")
    logger.info(f"Found project id: {project_id}!")
    download_links = dhub.search_files_from_project(project_id, "tableau_all_scope.xlsx")
    if download_links is None:
        logger.info("No download links found!")
        return pd.DataFrame()
    # Load the excel file into a pandas dataframe
    df = pd.read_excel(download_links[0], engine="openpyxl")
    return df


@asset(
    io_manager_key="postgres_replace",
    compute_kind="python",
    group_name="raw",
)
def cost_object_warehouse(dwrhs: MITWHRSResource):
    """This asset ingest cost object table from MIT warehouse"""
    query = (
        "SELECT COST_COLLECTOR_ID, DLC_KEY, DLC_NAME, SCHOOL_AREA, COST_COLLECTOR_EFFECTIVE_DATE "
        "FROM WAREUSER.COST_COLLECTOR"
    )
    rows = dwrhs.execute_query(query, chunksize=100000)
    columns = [
        "cost_collector_id",
        "dlc_key",
        "dlc_name",
        "school_area",
        "cost_collector_effective_date",
    ]
    df = pd.DataFrame(rows, columns=columns)
    df["last_update"] = datetime.now()
    n_dlcs, n_schools = df[["dlc_name", "school_area"]].nunique().values
    logger.info(f"The current cost_object table includes {n_dlcs} dlcs and {n_schools} school areas.")
    return df


# Sync processed table back to datahub
dhub_travel_spending = add_dhub_sync(
    asset_name="dhub_travel_spending",
    table_key=["staging", "stg_travel_spending"],
    config={
        "filename": "final_travel_spending.csv",
        "project_name": "Scope3 Business Travel",
        "description": "Travel Spending data with expense group, DLC, emission factors and more",
        "title": "Processed Travel Spending data",
    },
)
