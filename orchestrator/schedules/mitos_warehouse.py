from dagster import ScheduleDefinition
from dagster_dbt import build_schedule_from_dbt_selection

from orchestrator.assets.postgres import mitos_dbt_assets
from orchestrator.jobs.business_travel_job import business_asset_job
from orchestrator.jobs.website_content_health import website_content_health_job
from orchestrator.jobs.outdoor_heat_job import outdoor_heat_job

website_content_health_schedule = ScheduleDefinition(
    job=website_content_health_job,
    cron_schedule="0 9 1 * *",
)

outdoor_heat_schedule = ScheduleDefinition(
    job=outdoor_heat_job,
    cron_schedule="0 0 * * 1",  # Monday midnight UTC
)

materialize_dbt_models_schedule = build_schedule_from_dbt_selection(
    [mitos_dbt_assets],
    job_name="materialize_dbt_models",
    cron_schedule="0 0 * * *",
    dbt_select="fqn:*",
)
# The dbt helper only creates this job as the schedule's target; register it in Definitions.jobs
# so it stays launchable manually while the schedule is unregistered.
materialize_dbt_models_job = materialize_dbt_models_schedule.job

business_travel_schedule = ScheduleDefinition(job=business_asset_job, cron_schedule="0 0 1 * *")

# ponytail: all schedules paused; every job runs manually during the emission factor migration.
# To re-enable, add the schedules above back to this list.
schedules = []
