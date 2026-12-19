import dagster as dg
from dagster_sling import SlingConnectionResource, SlingResource
from dagster import EnvVar, Nothing


crossroads_db_connection = SlingConnectionResource(
    name="CROSSROADS_DB",
    type="postgres",
    connection_string=EnvVar("CROSSROADS_DATABASE_URL"),
)


crossroads_replication_config = {
    "source": "CROSSROADS_DB",
    "target": "WAREHOUSE_DB",

    "defaults": {
        "mode": "full-refresh",
        "object": "crossroads.{stream_table}",
    },

    "streams": {
        "public.project_hackatime_projects": None,
        "public.projects": None,
        "public.submissions": None,
        "public.users": None,
    },
}


@dg.asset(
    name="crossroads_warehouse_mirror",
    group_name="sling",
    compute_kind="sling",
)
def crossroads_warehouse_mirror(
    context: dg.AssetExecutionContext,
    sling: SlingResource,
) -> Nothing:
    """Replicates the entire Crossroads DB → warehouse in a single shot."""
    context.log.info("Starting Crossroads → warehouse Sling replication")

    for _ in sling.replicate(
        context=context,
        replication_config=crossroads_replication_config,
    ):
        pass

    context.log.info("Replication finished")
    context.add_output_metadata({"replicated": True})
    return None
