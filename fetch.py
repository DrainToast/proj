import asyncio
import random
from collections import defaultdict
from typing import List, Tuple, Optional
from urllib.parse import urlparse

import httpx
from loguru import logger
from dynaconf import Dynaconf
from rich.progress import Progress, SpinnerColumn, BarColumn, TextColumn, TimeElapsedColumn

settings = Dynaconf(settings_files=["config.json"])


def header_for(url: str) -> dict[str, str]:
    domain = urlparse(url).netloc
    host_cfg = settings.HTTP.HOST_OVERRIDES.get(domain)
    if host_cfg:
        return {
            "User-Agent": host_cfg.USER_AGENT,
            "From": host_cfg.FROM_EMAIL,
            "Referer": host_cfg.REFERER,
        }
    return {
        "User-Agent": settings.HTTP.USER_AGENT,
        "From": settings.HTTP.FROM_EMAIL,
        "Referer": settings.HTTP.REFERER,
    }


async def fetch_page(
    client: httpx.AsyncClient, url: str
) -> Tuple[str, Optional[httpx.Response], Optional[Exception]]:
    """
    Fetch a single page asynchronously.
    """
    try:
        response = await client.get(
            url, headers=header_for(url), timeout=settings.HTTP.TIMEOUT_SEC
        )
        return url, response, None
    except Exception as e:
        logger.error(f"Error fetching {url}: {e}")
        return url, None, e


def fetch_page_sync(
    url: str,
) -> Tuple[str, Optional[httpx.Response], Optional[Exception]]:
    """
    Synchronous wrapper around async fetch_page using a temporary AsyncClient.
    """
    async def _inner():
        async with httpx.AsyncClient() as client:
            return await fetch_page(client, url)

    try:
        return asyncio.run(_inner())
    except Exception as e:
        logger.error(f"Error fetching {url} synchronously: {e}")
        return url, None, e


async def fetch_all_pages(
    urls: List[str]
) -> List[Tuple[str, Optional[httpx.Response], Optional[Exception]]]:
    """
    Fetch multiple pages asynchronously with per-domain concurrency and optional delays.
    """
    async def fetch_page_with_semaphore(
        client: httpx.AsyncClient,
        url: str,
        semaphore: asyncio.Semaphore,
        delay_range: Tuple[float, float],
        task_id: int,
        progress: Progress,
    ) -> Tuple[str, Optional[httpx.Response], Optional[Exception]]:
        try:
            async with semaphore:
                if delay_range != (0, 0):
                    await asyncio.sleep(random.uniform(*delay_range))
                response = await client.get(
                    url, headers=header_for(url), timeout=settings.HTTP.TIMEOUT_SEC
                )
                progress.update(task_id, advance=1, description=f"[green]Fetched {url}")
                return url, response, None
        except Exception as e:
            logger.error(f"Error fetching {url}: {e}")
            progress.update(task_id, advance=1, description=f"[red]Failed {url}")
            return url, None, e

    domain_rate_limiting = settings.DOMAIN_RATE_LIMITING
    by_domain: defaultdict[str, List[str]] = defaultdict(list)
    for url in urls:
        domain = urlparse(url).netloc.upper()
        by_domain[domain].append(url)

    tasks: List[asyncio.Task] = []

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        TimeElapsedColumn(),
    ) as progress:
        total_tasks = len(urls)
        task_id = progress.add_task("[yellow]Fetching pages...", total=total_tasks)

        async with httpx.AsyncClient() as client:
            for domain, urls_in_domain in by_domain.items():
                cfg = domain_rate_limiting.get(
                    domain, domain_rate_limiting.get("GLOBAL")
                )
                semaphore = asyncio.Semaphore(getattr(cfg, "CONCURRENT_REQUESTS", 3))
                delay_range = getattr(cfg, "INTER_REQUEST_DELAY", (0, 0))

                for url in urls_in_domain:
                    tasks.append(
                        fetch_page_with_semaphore(
                            client, url, semaphore, delay_range, task_id, progress
                        )
                    )

            results = await asyncio.gather(*tasks, return_exceptions=True)

    final_results: List[
        Tuple[str, Optional[httpx.Response], Optional[Exception]]
    ] = []
    for res in results:
        if isinstance(res, Exception):
            final_results.append(("", None, res))
        else:
            final_results.append(res)

    return final_results
