import dagster as dg
from dagster_sling import SlingConnectionResource, SlingResource
from dagster import EnvVar, Nothing


explorables_db_connection = SlingConnectionResource(
    name="EXPLORABLES_DB",
    type="postgres",
    connection_string=EnvVar("EXPLORABLES_DATABASE_URL"),
)


explorables_replication_config = {
    "source": "EXPLORABLES_DB",
    "target": "WAREHOUSE_DB",

    "defaults": {
        "mode": "full-refresh",
        "object": "base_orchard_explorables.{stream_table}",
    },

    "streams": {
        "public.sessions": {
            "select": [
                "-token_hash",
            ],
        },
        "public.signups": None,
        "public.workshop_signups": None,
    },
}



@dg.asset(
    name="explorables_warehouse_mirror",
    group_name="sling",
    compute_kind="sling",
)
def explorables_warehouse_mirror(
    context: dg.AssetExecutionContext,
    sling: SlingResource,
) -> Nothing:
    """Replicates the Explorables DB → warehouse in a single shot."""
    context.log.info("Starting Explorables → warehouse Sling replication")

    for _ in sling.replicate(
        context=context,
        replication_config=explorables_replication_config,
    ):
        pass

    context.log.info("Replication finished")
    context.add_output_metadata({"replicated": True})
    return None
