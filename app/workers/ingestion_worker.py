import asyncio
import dramatiq
import logging
from dramatiq.brokers.redis import RedisBroker
from app.config import settings

# Setup logger
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

broker = RedisBroker(url=settings.redis_url)
dramatiq.set_broker(broker)


@dramatiq.actor
def run_process_push_event(repo_id: str, payload: dict):
    logger.info(f"[worker] Received push event for repo {repo_id}")
    return asyncio.run(process_push_event(repo_id, payload))


async def process_push_event(repo_id: str, payload: dict) -> dict:
    from app.db.session import async_session
    from app.db.models import Repo, File, Chunk
    from app.ingestion.indexer import ingest_file
    from sqlalchemy import select, delete

    logger.info(f"[process_push_event] Start processing repo {repo_id}")

    commits = payload.get("commits", [])
    logger.info(f"[process_push_event] Found {len(commits)} commits")

    removed, modified, added = set(), set(), set()
    for commit in commits:
        removed.update(commit.get("removed", []))
        modified.update(commit.get("modified", []))
        added.update(commit.get("added", []))

    modified -= added

    logger.info(f"[process_push_event] Files removed: {len(removed)}")
    logger.info(f"[process_push_event] Files added: {len(added)}")
    logger.info(f"[process_push_event] Files modified: {len(modified)}")

    results = {"removed": [], "indexed": [], "skipped": [], "errors": []}

    async with async_session() as session:

        for file_path in removed:
            try:
                logger.info(f"[process_push_event] Removing {file_path}")
                await session.execute(
                    delete(Chunk)
                    .where(Chunk.repo_id == repo_id)
                    .where(Chunk.file_path == file_path)
                )
                await session.execute(
                    delete(File)
                    .where(File.repo_id == repo_id)
                    .where(File.file_path == file_path)
                )
                await session.commit()
                results["removed"].append(file_path)
            except Exception as e:
                logger.error(f"[process_push_event] Error removing {file_path}: {e}")
                results["errors"].append({"file": file_path, "error": str(e)})

        for file_path in added | modified:
            try:
                logger.info(f"[process_push_event] Fetching {file_path}")
                content = await _fetch_file_from_github(repo_id, file_path, session)
                if content is None:
                    logger.warning(f"[process_push_event] Could not fetch {file_path}")
                    results["skipped"].append({"file": file_path, "reason": "could not fetch"})
                    continue

                logger.info(f"[process_push_event] Indexing {file_path}")
                result = await ingest_file(session, repo_id, file_path, content)

                if result["status"] == "indexed":
                    logger.info(f"[process_push_event] Indexed {file_path}")
                    results["indexed"].append(result)
                else:
                    logger.info(f"[process_push_event] Skipped {file_path}")
                    results["skipped"].append(result)

            except Exception as e:
                logger.error(f"[process_push_event] Error indexing {file_path}: {e}")
                results["errors"].append({"file": file_path, "error": str(e)})

    from app.api.connection_manager import manager
    logger.info(f"[worker] Publishing progress to devpulse:{repo_id}")

    manager.publish(repo_id, {
        "type": "index_progress",
        "message": f"Re-indexed {len(results['indexed'])} file(s), removed {len(results['removed'])} file(s)",
        "details": results,
    })

    logger.info(f"[worker] Done processing repo {repo_id}")
    logger.info(f"[worker] Results: {results}")

    return results


async def _fetch_file_from_github(repo_id: str, file_path: str, session) -> str | None:
    import httpx
    from app.db.models import Repo
    from sqlalchemy import select

    logger.info(f"[fetch_file] Fetching {file_path} for repo {repo_id}")

    repo = await session.scalar(select(Repo).where(Repo.id == repo_id))
    if not repo:
        logger.error(f"[fetch_file] Repo {repo_id} not found in DB")
        return None

    base = repo.github_url.replace("https://github.com/", "https://raw.githubusercontent.com/")
    url = f"{base}/main/{file_path}"

    try:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.get(url)
            if response.status_code == 200:
                logger.info(f"[fetch_file] Success {file_path}")
                return response.text
            else:
                logger.warning(f"[fetch_file] Failed {file_path} status={response.status_code}")
                return None
    except Exception as e:
        logger.error(f"[fetch_file] Exception fetching {file_path}: {e}")
        return None


@dramatiq.actor(max_retries=2)
def run_initial_index(repo_id: str, github_url: str):
    logger.info(f"[initial_index] Actor triggered for repo {repo_id}")
    asyncio.run(initial_index_repo(repo_id, github_url))


async def initial_index_repo(repo_id: str, github_url: str):
    from app.db.session import async_session
    from app.db.models import Repo
    from app.ingestion.indexer import ingest_file
    from app.ingestion.github_client import get_file_tree, get_file_content
    from sqlalchemy import update

    SUPPORTED = {".py"}

    logger.info(f"[initial_index] Starting initial index for {github_url}")

    async with async_session() as session:
        await session.execute(
            update(Repo).where(Repo.id == repo_id).values(status="indexing")
        )
        await session.commit()

    results = {"indexed": [], "skipped": [], "errors": []}

    try:
        tree = await get_file_tree(github_url)
        logger.info(f"[initial_index] Repo tree fetched")

        supported_files = [
            item for item in tree
            if any(item["path"].endswith(ext) for ext in SUPPORTED)
            and not any(skip in item["path"] for skip in ["node_modules", "__pycache__", ".env", "venv"])
        ]

        logger.info(f"[initial_index] {len(supported_files)} files to index")

        async with async_session() as session:
            for i, file in enumerate(supported_files):
                try:
                    logger.info(f"[initial_index] Fetching {file['path']}")
                    content = await get_file_content(github_url, file["path"])

                    if not content:
                        logger.warning(f"[initial_index] Skipped {file['path']} (no content)")
                        results["skipped"].append(file["path"])
                        continue

                    result = await ingest_file(session, repo_id, file["path"], content)

                    if result["status"] == "indexed":
                        results["indexed"].append(result)
                        logger.info(f"[initial_index] {i+1}/{len(supported_files)} Indexed {file['path']}")
                    else:
                        results["skipped"].append(result)

                except Exception as e:
                    logger.error(f"[initial_index] Error {file['path']}: {e}")
                    results["errors"].append({"file": file["path"], "error": str(e)})

        async with async_session() as session:
            await session.execute(
                update(Repo).where(Repo.id == repo_id).values(status="indexed")
            )
            await session.commit()

        from app.api.connection_manager import manager
        manager.publish(repo_id, {
            "type": "index_progress",
            "message": f"Initial index complete — {len(results['indexed'])} files indexed",
            "details": results,
        })

        logger.info(f"[initial_index] Completed indexing repo {repo_id}")

    except Exception as e:
        async with async_session() as session:
            await session.execute(
                update(Repo).where(Repo.id == repo_id).values(status="error")
            )
            await session.commit()

        logger.error(f"[initial_index] Failed repo {repo_id}: {e}")
        raise