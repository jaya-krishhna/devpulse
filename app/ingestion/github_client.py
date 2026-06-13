import httpx
from app.config import settings


def _parse_repo_url(github_url: str) -> tuple[str, str]:
    """
    Extract owner and repo name from a GitHub URL.
    https://github.com/owner/repo → ("owner", "repo")
    """
    parts = github_url.rstrip("/").removesuffix(".git").split("/")
    return parts[-2], parts[-1]


async def get_file_tree(github_url: str) -> list[dict]:
    """
    Fetch the full file tree of a repo using GitHub Trees API.
    Returns a flat list of file dicts with path and type.
    """
    owner, repo = _parse_repo_url(github_url)
    url = f"https://api.github.com/repos/{owner}/{repo}/git/trees/HEAD?recursive=1"

    headers = {"Accept": "application/vnd.github+json"}
    if hasattr(settings, "github_token") and settings.github_token:
        headers["Authorization"] = f"Bearer {settings.github_token}"

    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.get(url, headers=headers)
        response.raise_for_status()
        data = response.json()

    return [
        item for item in data.get("tree", [])
        if item["type"] == "blob"  # files only, not directories
    ]


async def get_file_content(github_url: str, file_path: str) -> str | None:
    """
    Fetch raw content of a single file from GitHub.
    """
    owner, repo = _parse_repo_url(github_url)
    url = f"https://raw.githubusercontent.com/{owner}/{repo}/HEAD/{file_path}"

    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.get(url)
        if response.status_code == 200:
            return response.text
        return None


async def register_webhook(github_url: str, webhook_url: str, secret: str) -> dict:
    """
    Register a webhook on a GitHub repo via API.
    Requires a GitHub token with admin:repo_hook scope.
    Returns the created webhook data.
    """
    owner, repo = _parse_repo_url(github_url)
    url = f"https://api.github.com/repos/{owner}/{repo}/hooks"

    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {settings.github_token}",
    }

    payload = {
        "name": "web",
        "active": True,
        "events": ["push"],
        "config": {
            "url": webhook_url,
            "content_type": "json",
            "secret": secret,
        },
    }

    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.post(url, json=payload, headers=headers)
        response.raise_for_status()
        return response.json()