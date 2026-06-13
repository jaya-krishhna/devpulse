# scripts/delete_repo.py
import asyncio, sys
sys.path.append(".")

from app.db.session import async_session
from app.db.models import Repo, File, Chunk
from sqlalchemy import delete, select

async def main():
    async with async_session() as session:
        repos = (await session.execute(select(Repo))).scalars().all()
        for r in repos:
            print(f"{r.id}  {r.status}  {r.github_url}")

        repo_id = input("\nPaste repo_id to delete: ").strip()

        await session.execute(delete(Chunk).where(Chunk.repo_id == repo_id))
        await session.execute(delete(File).where(File.repo_id == repo_id))
        await session.execute(delete(Repo).where(Repo.id == repo_id))
        await session.commit()
        print("✅ Deleted")

asyncio.run(main())