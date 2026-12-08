import os

import boto3
from dagster import Definitions, load_assets_from_modules, resource
from dagster_dbt import DbtCliResource
from dagster_aws.pipes import PipesECSClient, PipesLambdaClient
from dagster_aws.s3 import S3Resource

from orchestrator.resources.postgres_io_manager import (
    PostgreSQLPandasIOManager,
    PostgreConnResources,
)

from orchestrator.assets.postgres import mitos_dbt_assets
from orchestrator.assets import (
    business_travel,
    confluence_wiki,
    knowledge,
    website_content_health,
    commuting,
    transit,
    construction,
    emission_factors,
    food,
    parking,
    purchased_goods,
    waste,
    ghg_inventory,
    ghg_footprint,
    campus_facility,
    engagement,
    campus_utility,
)
from orchestrator.assets import indoor_heat, outdoor_heat
from orchestrator.jobs.business_travel_job import business_asset_job
from orchestrator.jobs.confluence_wiki_snapshot import confluence_wiki_snapshot_job
from orchestrator.jobs.knowledge_publish import knowledge_publish_job
from orchestrator.jobs.website_content_health import (
    website_content_health_job,
    website_content_health_link_check_job,
)
from orchestrator.jobs.construction_job import construction_asset_job
from orchestrator.jobs.emission_factor_archive import emission_factor_archive_job
from orchestrator.jobs.commuting_job import commuting_asset_job
from orchestrator.jobs.food_job import food_asset_job
from orchestrator.jobs.ghg_inventory import ghg_job
from orchestrator.jobs.parking_job import parking_asset_job
from orchestrator.jobs.purchased_goods import pgs_job
from orchestrator.jobs.waste_job import waste_asset_job
from orchestrator.jobs.dlc_footprint import footprint_job
from orchestrator.jobs.engagement import attendance_job
from orchestrator.jobs.campus_utility import campus_utility_job
from orchestrator.jobs.indoor_heat_job import indoor_heat_job
from orchestrator.jobs.indoor_heat_calibration_job import indoor_heat_calibration_job
from orchestrator.jobs.outdoor_heat_job import outdoor_heat_job
from orchestrator.constants import (
    dbt_project_dir,
    DWRHS_CREDENTIALS,
    PG_CREDENTIALS,
    EM_CREDENTIALS,
    dh_api_key,
    ARCGIS_CLIENT_ID,
    ARCGIS_CLIENT_SECRET,
    ARCGIS_ORG_URL,
)
from orchestrator.resources.arcgis import ArcGISResource
from orchestrator.resources.datahub import DataHubResource
from orchestrator.resources.dropbox import DropboxResource
from orchestrator.resources.confluence import ConfluenceResource
from orchestrator.resources.mit_warehouse import MITWHRSResource
from orchestrator.resources.playwright import PlaywrightBrowserResource
from orchestrator.schedules.mitos_warehouse import materialize_dbt_models_job, schedules
from orchestrator.sensors.s3_bucket import sensor_ghg_manual

### TODO: Set a utility function folders, and implement recursive search for jobs and schedules.
# https://github.com/dagster-io/dagster/issues/12359

construction_assets = load_assets_from_modules([construction])
emission_factor_assets = load_assets_from_modules([emission_factors])
business_travel_assets = load_assets_from_modules([business_travel])
confluence_wiki_assets = load_assets_from_modules([confluence_wiki])
knowledge_assets = load_assets_from_modules([knowledge])
waste_assets = load_assets_from_modules([waste])
commuting_assets = load_assets_from_modules([commuting])
parking_assets = load_assets_from_modules([parking])
purchased_goods_assets = load_assets_from_modules([purchased_goods])
food_assets = load_assets_from_modules([food])
all_scopes_assets = load_assets_from_modules([ghg_inventory])
footprint_assets = load_assets_from_modules([ghg_footprint])
campus_facility_assets = load_assets_from_modules([campus_facility])
engagement_assets = load_assets_from_modules([engagement])
utility_assets = load_assets_from_modules([campus_utility])
website_content_assets = load_assets_from_modules([website_content_health])
transit_assets = load_assets_from_modules([transit])
indoor_heat_assets = load_assets_from_modules([indoor_heat])
outdoor_heat_assets = load_assets_from_modules([outdoor_heat])


@resource
def lambda_pipes_client_resource():
    return PipesLambdaClient(client=boto3.client("lambda"))


@resource
def ecs_pipes_client_resource():
    return PipesECSClient(client=boto3.client("ecs"))


defs = Definitions(
    assets=[mitos_dbt_assets]
    + construction_assets
    + emission_factor_assets
    + business_travel_assets
    + confluence_wiki_assets
    + knowledge_assets
    + waste_assets
    + commuting_assets
    + parking_assets
    + purchased_goods_assets
    + food_assets
    + all_scopes_assets
    + footprint_assets
    + campus_facility_assets
    + engagement_assets
    + utility_assets
    + website_content_assets
    + transit_assets
    + indoor_heat_assets
    + outdoor_heat_assets,
    schedules=schedules,
    jobs=[
        materialize_dbt_models_job,
        business_asset_job,
        confluence_wiki_snapshot_job,
        knowledge_publish_job,
        construction_asset_job,
        emission_factor_archive_job,
        waste_asset_job,
        commuting_asset_job,
        parking_asset_job,
        pgs_job,
        food_asset_job,
        ghg_job,
        footprint_job,
        attendance_job,
        campus_utility_job,
        website_content_health_job,
        website_content_health_link_check_job,
        indoor_heat_job,
        indoor_heat_calibration_job,
        outdoor_heat_job,
    ],
    sensors=[sensor_ghg_manual],
    resources={
        "dbt": DbtCliResource(project_dir=os.fspath(dbt_project_dir)),
        "postgres_replace": PostgreSQLPandasIOManager(**PG_CREDENTIALS),
        "postgres_append": PostgreSQLPandasIOManager(**PG_CREDENTIALS, write_method="append"),
        "pg_engine": PostgreConnResources(**PG_CREDENTIALS),
        "em_connect": PostgreConnResources(**EM_CREDENTIALS),
        "dhub": DataHubResource(auth_token=dh_api_key),
        "dwrhs": MITWHRSResource(**DWRHS_CREDENTIALS),
        "confluence": ConfluenceResource(
            auth_token=os.getenv("CONFLUENCE_PAT", ""),
            base_url=os.getenv("CONFLUENCE_BASE_URL", "https://wikis.mit.edu/confluence"),
            space_key=os.getenv("CONFLUENCE_SPACE_KEY", "MITOS"),
        ),
        "s3": S3Resource(region_name="us-east-1"),
        "lambda_pipes_client": lambda_pipes_client_resource,
        "ecs_pipes_client": ecs_pipes_client_resource,
        "playwright_browser": PlaywrightBrowserResource(base_url="https://sustainability.mit.edu"),
        "transit_browser": PlaywrightBrowserResource(
            base_url="https://passprogram.mbta.com",
            accept_downloads=True,
        ),
        "dropbox": DropboxResource(),
        "arcgis": ArcGISResource(
            client_id=ARCGIS_CLIENT_ID,
            client_secret=ARCGIS_CLIENT_SECRET,
            org_url=ARCGIS_ORG_URL,
        ),
    },
)
