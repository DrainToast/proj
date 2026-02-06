import asyncio
import re
from bs4 import BeautifulSoup
from dynaconf import Dynaconf
from loguru import logger

from database import Document, database_pg
from fetch import fetch_all_pages

settings = Dynaconf(settings_files=["config.json"])


async def get_documents_missing_raw() -> list[Document]:
    async with database_pg as db:
        docs = await db.get_documents_where(
            Document.corrected_path != None,
            Document.corrected_path != "",
            Document.page_raw == None,
        )
        logger.info(f"Documents missing raw HTML: {len(docs)}")
        return list(docs)


async def get_documents_ready_for_stripping() -> list[Document]:
    async with database_pg as db:
        docs = await db.get_documents_where(
            Document.page_raw != None,
            Document.page_raw != "",
        )
        logger.info(f"Documents ready for stripping: {len(docs)}")
        return list(docs)


async def fetch_raw_pages(urls: list[str]) -> dict[str, str]:
    results = await fetch_all_pages(urls)
    for url, _, _ in results:
        logger.info(f"Fetched {url}")
    return {url: resp.text for url, resp, _ in results if resp}


async def attach_and_store_raw_pages(docs: list[Document], raw_pages: dict[str, str]):
    for doc in docs:
        url = doc.get_url()
        raw = raw_pages.get(url)

        if not raw:
            logger.warning(f"No raw page for {url}")
            continue

        if len(raw) * 4 > settings.FILTERING.MAX_RAW_PAGE_SIZE:
            doc.page_raw = None
            doc.ignore = True
        else:
            doc.page_raw = raw

    async with database_pg as db:
        await db.upsert_documents_batch(docs)


def resolve_scraping_config(domain: str, path: str) -> dict:
    domain_info = settings.SCRAPING_INFO.get(domain.upper())
    if not domain_info:
        raise ValueError(f"No scraping config for domain: {domain}")

    for config in domain_info:
        if any(path.startswith(p) for p in config["PATH"]):
            return config

    raise ValueError(f"No scraping config for path: {domain}{path}")


def get_nodes_from_page(soup: BeautifulSoup, pipeline: dict) -> list:
    nodes = [soup]
    key_map = {"CLASS": "class_", "ATTR": "attrs", "ID": "id"}

    for rule in pipeline.get("SELECT", []):
        tag = rule["TAG"]
        bs_kwargs = {key_map[k]: rule[k] for k in key_map if k in rule}
        nodes = [child for node in nodes for child in node.find_all(tag, **bs_kwargs)]

    for rule in pipeline.get("FILTER", []):
        if rule["TYPE"] == "REGEX":
            pattern = re.compile(rule["RE"], re.IGNORECASE)
            allowed = set(rule.get("ALLOWED", []))
            nodes = [
                node for node in nodes
                if (match := pattern.search(str(node))) and
                   ((val := match.group(1) if match.groups() else match.group(0)).strip() in allowed)
            ]
        elif rule["TYPE"] == "TEXT_EQUALS":
            allowed = set(rule["ALLOWED"])
            tag_name = rule["TAG"]
            nodes = [node for node in nodes if (elem := node.find(tag_name)) and elem.text.strip() in allowed]

    if extract_rule := pipeline.get("EXTRACT"):
        tag = extract_rule.get("TAG")
        if tag == "text":
            nodes = [node.get_text(strip=True) for node in nodes]
        else:
            nodes = [elem for node in nodes if (elem := node.find(tag))]

    return nodes


def extract_clean_text(nodes: list, parser: str = "lxml") -> str:
    """Extract plain text from nodes and remove all HTML/script/style tags."""
    if not nodes:
        return ""

    # Join all node content
    if isinstance(nodes[0], str):
        text = "\n\n".join(nodes)
    else:
        text = "\n\n".join(node.get_text(strip=True) for node in nodes)

    # Remove script/style and extra HTML tags
    soup = BeautifulSoup(text, parser)
    for tag in soup(["script", "style"]):
        tag.decompose()
    clean_text = soup.get_text(separator="\n", strip=True)
    return clean_text


async def process_document(doc: Document) -> None:
    try:
        config = resolve_scraping_config(doc.domain_name, doc.corrected_path)
    except ValueError as e:
        logger.warning(f"Skipping {doc.get_url()}: {e}")
        return

    parser = config.get("PARSER", "lxml")
    pipeline = config["PIPELINE"]

    soup = BeautifulSoup(doc.page_raw, parser)
    nodes = get_nodes_from_page(soup, pipeline)

    if nodes:
        clean_text = extract_clean_text(nodes, parser)
        doc.page_stripped = clean_text
        preview = clean_text.replace("\n", " ")[:100]
        logger.info(f"Processed {doc.get_url()}: {preview}{'...' if len(clean_text) > 100 else ''}")
    else:
        logger.warning(f"No content extracted from {doc.get_url()}")


async def main():
    missing_docs = await get_documents_missing_raw()
    if missing_docs:
        urls = [doc.get_url() for doc in missing_docs]
        raw_pages = await fetch_raw_pages(urls)
        await attach_and_store_raw_pages(missing_docs, raw_pages)
        logger.info(f"Fetched and stored {len(missing_docs)} raw pages")

        # Now process the documents we just fetched
        for doc in missing_docs:
            if doc.page_raw:  # Only process if fetch succeeded
                await process_document(doc)

        async with database_pg as db:
            await db.upsert_documents_batch(missing_docs)
        logger.info(f"Processed {len(missing_docs)} documents")

if __name__ == "__main__":
    asyncio.run(main())
