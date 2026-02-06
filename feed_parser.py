import asyncio
import urllib
import feedparser
from loguru import logger
from pydantic import BaseModel
import httpx
from urllib.parse import urlparse
import time
from datetime import datetime, timezone, timedelta
from typing import Optional
from dateutil import parser as dateutil_parser
from dateutil import tz

from dynaconf import Dynaconf
settings = Dynaconf(
    settings_files=["config.json"],
)

from fetch import fetch_page, fetch_all_pages
from database import database_pg

class FeedItem(BaseModel):
    title: str
    domain: str
    path: str
    uploaded: Optional[datetime] = None

    def get_full_path(self) -> str:
        return f"{self.domain}{self.path}"

def header_for(url: str) -> dict:
    domain = urlparse(url).netloc
    host_cfg = settings.HTTP.HOST_OVERRIDES.get(domain)
    if host_cfg:
        return {
            "User-Agent": host_cfg.USER_AGENT,
            "From": host_cfg.FROM_EMAIL,
            "Referer": host_cfg.REFERER
        }
    return {
        "User-Agent": settings.HTTP.USER_AGENT,
        "From": settings.HTTP.FROM_EMAIL,
        "Referer": settings.HTTP.REFERER
    }

def split_url(url: str) -> tuple[str, str]:
    parsed = urlparse(url)
    return (parsed.netloc, parsed.path)


def parse_feed(feed_text: str) -> list[FeedItem]:
    feed = feedparser.parse(feed_text)
    items = []

    tzinfos = {
        'EST': tz.gettz('America/New_York'),
        'EDT': tz.gettz('America/New_York'),
    }

    for e in feed.entries:
        domain, path = split_url(e.link)
        dt_text = getattr(e, "published", None) or getattr(e, "updated", None)
        if dt_text:
            uploaded = dateutil_parser.parse(dt_text, tzinfos=tzinfos)
            if uploaded.tzinfo is None:
                uploaded = uploaded.replace(tzinfo=timezone.utc)
            else:
                uploaded = uploaded.astimezone(timezone.utc)
        else:
            uploaded = None

        items.append(
            FeedItem(
                title=e.title,
                domain=domain,
                path=path,
                uploaded=uploaded,
            )
        )

    return items


def filter_items(items: list[FeedItem]) -> list[FeedItem]:
    max_age_hours = settings.FILTERING.MAX_AGE_HOURS
    ignore_paths = tuple(settings.FILTERING.IGNORE_PATHS)
    now = datetime.now(timezone.utc)

    return [
        item for item in items
        if not f"{item.domain}{item.path}".startswith(ignore_paths)
        and (item.uploaded is None or (now - item.uploaded) <= timedelta(hours=max_age_hours))
    ]

async def deduplicate_feed_items(feed_items: list[FeedItem]) -> list[FeedItem]:
    async with database_pg as db:
        existing = await db.get_documents_younger_than(days=5)
        existing_urls = set(f"{doc.domain_name}{doc.fetched_path}" for doc in existing)

    deduped = [item for item in feed_items if f"{item.domain}{item.path}" not in existing_urls]
    return deduped

async def fetch_all_feeds(urls: list[str]) -> list[FeedItem]:
    results = await fetch_all_pages(urls)  # use your fetch.py module

    feed_items = []
    for url, response, exc in results:
        if exc:
            logger.error(f"Failed to fetch {url}: {exc}")
            continue
        if response is None or not (200 <= response.status_code < 400):
            logger.warning(f"Bad status {response.status_code if response else 'N/A'} from {url}")
            continue

        feed_items.extend(parse_feed(response.text))

    return feed_items

async def fetch_and_store_feeds():
    urls = settings.FEEDS.URLS
    feed_items = await fetch_all_feeds(urls)

    # Apply your new filtering logic
    filtered_items = filter_items(feed_items)
    logger.info(f"{len(filtered_items)} items after filtering")

    # Deduplicate against existing database entries
    deduped_items = await deduplicate_feed_items(filtered_items)
    logger.info(f"{len(deduped_items)} items after deduplication")

    async with database_pg as db:
        for item in deduped_items:
            created = await db.create_document(
                title=item.title,
                domain_name=item.domain,
                fetched_path=item.path,
                uploaded=item.uploaded
            )
            if created:
                logger.info(f"Created document: {item.get_full_path()}")
            else:
                logger.info(f"Document already exists: {item.get_full_path()}")

if __name__ == "__main__":
    asyncio.run(fetch_and_store_feeds())
