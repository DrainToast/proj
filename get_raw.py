import asyncio
from dynaconf import Dynaconf
from loguru import logger

from database import Document, database_pg
from fetch import fetch_all_pages
from sqlalchemy import and_  # for proper filtering

# Load settings
settings = Dynaconf(settings_files=["config.json"])


async def get_all_documents_to_process() -> list[Document]:
    """
    Fetch documents that have a corrected path and no raw page yet.
    """
    async with database_pg as db:
        docs = await db.get_documents_where(
            Document.corrected_path != None,
            Document.corrected_path != "",
            Document.page_raw == None,
        )
        logger.info(f"[load] Loaded {len(docs)} documents to process")
        return list(docs)


async def get_raw_pages(urls: list[str]) -> dict[str, str]:
    """
    Fetch raw page content for a list of URLs.
    Returns a dictionary mapping URL -> page content.
    """
    results = await fetch_all_pages(urls)
    raw_pages = {}
    for url, response, _ in results:
        if response:
            raw_pages[url] = response.text
            logger.info(f"[fetch] Fetched page for {url}")
        else:
            logger.warning(f"[fetch] Failed to fetch page for {url}")
    return raw_pages


async def insert_raw_pages(docs: list[Document], raw_pages: dict[str, str]):
    """
    Update documents with their raw page content and upsert into the database.
    """
    updated_documents = []
    for doc in docs:
        url = doc.get_url()
        raw = raw_pages.get(url)
        if raw is None:
            logger.warning(f"[insert] No raw page for {url}")
            continue
        doc.page_raw = raw
        updated_documents.append(doc)

    if updated_documents:
        async with database_pg as db:
            await db.upsert_documents_batch(updated_documents)
        logger.info(f"[insert] Updated {len(updated_documents)} documents")


async def main():
    # 1. Load documents
    docs = await get_all_documents_to_process()
    if not docs:
        logger.info("[main] No documents to process")
        return

    # 2. Fetch pages
    urls = [doc.get_url() for doc in docs]
    raw_pages = await get_raw_pages(urls)

    # 3. Insert/update raw pages
    await insert_raw_pages(docs, raw_pages)


if __name__ == "__main__":
    asyncio.run(main())
