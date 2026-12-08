from orchestrator.jobs.website_content_health import website_content_health_link_check_job
from orchestrator.schedules.mitos_warehouse import website_content_health_schedule


def test_website_content_health_schedule_exists():
    assert website_content_health_schedule is not None


def test_website_content_health_link_check_job_exists():
    assert website_content_health_link_check_job is not None


def test_no_schedules_registered():
    from orchestrator import defs

    assert list(defs.schedules or []) == []


def test_materialize_dbt_models_job_registered_without_schedule():
    from orchestrator import defs

    assert defs.resolve_job_def("materialize_dbt_models").name == "materialize_dbt_models"
