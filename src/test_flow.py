from prefect import flow
from prefect.runner.storage import GitRepository
from prefect.logging import get_logger

@flow
async def master_flow():
    logger = get_logger()
    logger.info("Started master flow")
    await subflow(val="subflow successful")


@flow
async def subflow(val: str):
    logger = get_logger()
    logger.info(f"Started subflow with val={val}")


if __name__ == "__main__":
    repo = GitRepository(
        url="https://github.com/slothtopus/prefect-bug.git",
        branch="main",
    )

    flow.from_source(
        source=repo,
        entrypoint="src/test_flow.py:master_flow",
    ).to_deployment(
        name="master_flow",
        work_pool_name="vm-process-pool",
    ).apply()

