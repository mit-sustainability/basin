import importlib
import sys

import boto3

from orchestrator.resources.confluence import ConfluenceResource


def test_importing_orchestrator_does_not_create_lambda_client(monkeypatch):
    original_module = sys.modules.pop("orchestrator", None)

    def fail_if_called(*args, **kwargs):
        raise AssertionError("boto3.client should not be called during orchestrator import")

    monkeypatch.setattr(boto3, "client", fail_if_called)

    try:
        importlib.import_module("orchestrator")
    finally:
        sys.modules.pop("orchestrator", None)
        if original_module is not None:
            sys.modules["orchestrator"] = original_module


def test_orchestrator_definitions_register_confluence_resource():
    import orchestrator

    confluence_resource = orchestrator.defs.resources["confluence"]

    assert isinstance(confluence_resource, ConfluenceResource)
    assert confluence_resource.base_url == "https://wikis.mit.edu/confluence"
    assert confluence_resource.space_key == "MITOS"


def test_orchestrator_definitions_register_knowledge_publish_job():
    import orchestrator

    job = orchestrator.defs.resolve_job_def("knowledge_publish_job")

    assert {key.to_user_string() for key in job.asset_layer.executable_asset_keys} == {
        "knowledge_mkdocs_documents",
        "knowledge_confluence_documents",
        "knowledge_bundle",
        "knowledge_published",
    }


def test_orchestrator_definitions_register_emission_factor_archive_job():
    import orchestrator

    job = orchestrator.defs.resolve_job_def("emission_factor_archive_job")

    assert {
        "annual_cpi_index",
        "ef_archive_supply_chain",
        "ef_archive_cornerstone_eeio",
        "ef_archive_ghg_ef_hub",
        "ef_archive_simap_food",
        "raw/emission_factor_assignment",
        "staging/stg_emission_factor_archive",
        "staging/emission_factor_by_fiscal_year",
    } <= {key.to_user_string() for key in job.asset_layer.executable_asset_keys}



EF_AND_CPI = {
    "annual_cpi_index",
    "ef_archive_supply_chain",
    "ef_archive_cornerstone_eeio",
    "ef_archive_ghg_ef_hub",
    "ef_archive_simap_food",
    "raw/emission_factor_assignment",
    "staging/stg_emission_factor_archive",
    "staging/emission_factor_by_fiscal_year",
}


def _job_keys(name):
    import orchestrator

    return {key.to_user_string() for key in orchestrator.defs.resolve_job_def(name).asset_layer.executable_asset_keys}


def test_only_emission_factor_archive_job_refreshes_factors_and_cpi():
    assert EF_AND_CPI <= _job_keys("emission_factor_archive_job")
    for job in ["business_asset_job", "purchased_goods_job", "waste_asset_job", "construction_asset_job"]:
        assert not EF_AND_CPI & _job_keys(job), job


def test_pipeline_jobs_keep_their_own_assets():
    assert {"travel_spending", "staging/stg_cost_object_rollup", "staging/stg_travel_spending", "dhub_travel_spending"} <= _job_keys("business_asset_job")
    assert {"purchased_goods_invoice", "purchased_goods_mapping", "staging/stg_purchased_goods_invoice"} <= _job_keys("purchased_goods_job")
    assert {"newbatch_waste_recycle", "raw/waste_stream_factor_map", "staging/waste_stream_emission_factor", "final/final_waste_emission"} <= _job_keys("waste_asset_job")
