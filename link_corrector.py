import asyncio
import os
import re
from urllib.parse import urlparse

import httpx
from bs4 import BeautifulSoup
from dynaconf import Dynaconf
from loguru import logger

from database import Document, database_pg
from fetch import fetch_all_pages

settings = Dynaconf(settings_files=["config.json"])


def link_filter(record):
    return record["extra"].get("link_log") is True


logger.add(
    "link_debug.log",
    level="DEBUG",
    rotation="10 MB",
    encoding="utf-8",
    filter=link_filter,
)


async def get_all_documents_to_process() -> list[Document]:
    async with database_pg as db:
        docs = await db.get_documents_where(Document.corrected_path == None)
        logger.info(f"[load] Loaded {len(docs)} documents to process")
        return list(docs)


def get_page_processing_info(domain: str, path: str) -> dict:
    domain_info = settings.URL_STRUCTURE.get(domain.upper())
    if not domain_info:
        logger.warning(f"[process] No page processing info for {domain}{path}")
        return {}

    for i in domain_info:
        if any(path.startswith(p) for p in i["PATH"]):
            return i

    logger.debug(f"[process] No match for {path} in any configured paths for {domain}")
    return {}


def _split(documents: list[Document]) -> tuple[list[Document], list[Document]]:
    leaf = []
    non_leaf = []
    for document in documents:
        info = get_page_processing_info(document.domain_name, document.fetched_path)
        if not info:
            logger.warning(
                f"No processing info for {document.domain_name}{document.fetched_path}"
            )
            continue

        is_leaf = info.get("IS_LEAF_PAGE")
        if not isinstance(is_leaf, bool):
            logger.error(f"[process] IS_LEAF_PAGE must be bool, got {is_leaf}")
            is_leaf = False

        if is_leaf:
            document.corrected_path = document.fetched_path
            leaf.append(document)
        else:
            non_leaf.append(document)

    return leaf, non_leaf


def get_all_links(domain: str, path: str, page: str) -> list[str]:
    soup = BeautifulSoup(page, "lxml")

    info = get_page_processing_info(domain, path)
    if not info:
        raise Exception(f"No processing info for {domain}{path}")
    if "CLASS_WITH_LINKS" not in info:
        raise Exception(f"No CLASS_WITH_LINKS in {domain}{path}")
    class_with_links = info["CLASS_WITH_LINKS"]

    link_blocks = soup.find_all(class_=class_with_links)
    if not link_blocks:
        raise Exception(f"No link blocks found in {domain}{path}\n{page}")

    links = []
    for block in link_blocks:
        for a in block.find_all("a", href=True):
            href = str(a["href"]).strip()
            if href.startswith(("http://", "https://", "/")):
                links.append(href)

    return links


async def with_correct_path(document: Document, page_text: str) -> Document:
    info = get_page_processing_info(document.domain_name, document.fetched_path)
    if "CORRECT_LINK_REGEX" not in info:
        raise Exception(
            f"No CORRECT_LINK_REGEX for {document.domain_name}{document.fetched_path}"
        )

    links = get_all_links(document.domain_name, document.fetched_path, page_text)

    match = next(
        (
            link
            for regex in info["CORRECT_LINK_REGEX"]
            for link in links
            if re.match(regex, os.path.basename(urlparse(link).path))
        ),
        None,
    )
    if match:
        document.corrected_path = match
        return document

    raise Exception(
        f"No CORRECT_LINK_REGEX match for {document.domain_name}{document.fetched_path}"
    )


async def get_processed_documents(documents: list[Document]) -> list[Document]:
    leaf, non_leaf = _split(documents)
    urls = [f"https://{doc.domain_name}{doc.fetched_path}" for doc in non_leaf]
    results = await fetch_all_pages(urls)

    # Safely build URL -> text mapping
    url_to_text = {}
    for url, response, error in results:
        if response:
            url_to_text[url] = response.text
        else:
            logger.warning(f"Failed to fetch {url}: {error}")

    non_leaf_processed = []
    for doc in non_leaf:
        page_text = url_to_text.get(f"https://{doc.domain_name}{doc.fetched_path}")
        if page_text:
            try:
                processed_doc = await with_correct_path(doc, page_text)
                non_leaf_processed.append(processed_doc)
            except Exception as e:
                logger.error(f"Failed processing {doc.domain_name}{doc.fetched_path}: {e}")
        else:
            logger.warning(f"No response for {doc.domain_name}{doc.fetched_path}")

    return leaf + non_leaf_processed


async def update_documents() -> None:
    documents = await get_all_documents_to_process()
    documents = await get_processed_documents(documents)
    async with database_pg as db:
        await db.upsert_documents_batch(documents)


if __name__ == "__main__":
    asyncio.run(update_documents())
