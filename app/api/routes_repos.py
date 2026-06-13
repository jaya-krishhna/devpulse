from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from pydantic import BaseModel
from app.db.session import get_session
from app.db.models import Repo
import shortuuid

router = APIRouter()


class ConnectRepoRequest(BaseModel):
    github_url: str


@router.post("/repos")
async def connect_repo(
    request: ConnectRepoRequest,
    session: AsyncSession = Depends(get_session),
):
    """
    Connect a public GitHub repo to DevPulse.
    Creates a repo record and enqueues the initial index job.
    """
    github_url = request.github_url.rstrip("/")

    # Validate it looks like a GitHub URL
    if not github_url.startswith("https://github.com/"):
        raise HTTPException(status_code=400, detail="Must be a valid GitHub URL")

    # Check if already connected
    existing = await session.scalar(
        select(Repo).where(Repo.github_url == github_url)
    )
    if existing:
        return {
            "repo_id": existing.id,
            "status": existing.status,
            "message": "Repo already connected",
        }

    # Create repo record
    repo = Repo(github_url=github_url, status="pending")
    session.add(repo)
    await session.commit()

    # Enqueue initial index job
    from app.workers.ingestion_worker import run_initial_index
    run_initial_index.send(str(repo.id), github_url)

    return {
        "repo_id": str(repo.id),
        "status": "pending",
        "message": "Repo connected — initial indexing started",
    }


@router.get("/repos")
async def list_repos(session: AsyncSession = Depends(get_session)):
    """List all connected repos with their status."""
    repos = (await session.execute(select(Repo))).scalars().all()
    return [
        {
            "repo_id": r.id,
            "github_url": r.github_url,
            "status": r.status,
            "created_at": r.created_at.isoformat(),
        }
        for r in repos
    ]