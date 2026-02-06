from dynaconf import Dynaconf
from sqlmodel import SQLModel, Field, select
from sqlalchemy import Column, Text as SA_Text, inspect, func, DateTime, tuple_
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from functools import wraps
from typing import Optional
from datetime import datetime, timedelta, timezone
from rich.console import Console
from rich.table import Table
from rich import box
from rich.panel import Panel

import argparse
import asyncio

console = Console()
settings = Dynaconf(settings_files=["config.json"])


class Document(SQLModel, table=True):
    domain_name: str = Field(primary_key=True, max_length=64)
    fetched_path: str = Field(primary_key=True, max_length=1024)
    title: Optional[str] = Field(default=None, max_length=1024)
    uploaded: Optional[datetime] = Field(default=None, sa_column=Column(DateTime(timezone=True)))
    language: Optional[str] = Field(default=None, max_length=2)
    corrected_path: Optional[str] = Field(default=None, max_length=1024)
    page_hash: Optional[str] = Field(default=None, max_length=32, index=True)
    page_raw: Optional[str] = Field(sa_column=Column(SA_Text), default=None)  # Changed from page_full
    page_stripped: Optional[str] = Field(sa_column=Column(SA_Text), default=None)
    ignore: Optional[bool] = Field(default=False)  # Added field

    def get_url(self) -> str:  # Added method
        """Return the full URL for this document."""
        path = self.corrected_path if self.corrected_path else self.fetched_path
        return f"https://{self.domain_name}{path}"


def print_pretty_document(doc: Document):
    table_obj = SQLModel.metadata.tables["document"]
    colnames = list(table_obj.c.keys())
    table = Table(title=f"Document: {doc.domain_name} / {doc.fetched_path}", box=box.ROUNDED, expand=True)
    table.add_column("Field", style="cyan", no_wrap=True)
    table.add_column("Value", style="green", overflow="ellipsis")
    for c in colnames:
        table.add_row(c, str(getattr(doc, c) if getattr(doc, c) is not None else "-"))
    console.print(table)


class _Database:
    def __init__(self, dsn: str):
        self._engine = create_async_engine(dsn, echo=False, future=True)
        self._Session = async_sessionmaker(self._engine, expire_on_commit=False, class_=AsyncSession)
        self._session = None

    async def __aenter__(self):
        self._session = self._Session()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if exc:
            await self._session.rollback()
        else:
            await self._session.commit()
        await self._session.close()

    @staticmethod
    def _ensure_session(func):
        @wraps(func)
        async def wrapper(self, *args, **kwargs):
            return await func(self, *args, **kwargs)
        return wrapper

    async def create_db_and_tables(self):
        async with self._engine.begin() as conn:
            await conn.run_sync(SQLModel.metadata.create_all)
        console.print(Panel("[green]Database tables created successfully[/green]", title="Success"))

    async def drop_db_and_tables(self):
        async with self._engine.begin() as conn:
            def sync_tables(c): return inspect(c).get_table_names()
            tables = await conn.run_sync(sync_tables)
            await conn.run_sync(SQLModel.metadata.drop_all)
        console.print(Panel(f"[red]Dropped {len(tables)} tables: {', '.join(tables)}[/red]", title="Dropped"))
        return len(tables)

    @_ensure_session
    async def get_db_stats(self):
        stats = {}
        async with self._engine.connect() as conn:
            def sync_tables(c): return inspect(c).get_table_names()
            tables = await conn.run_sync(sync_tables)

        for t in tables:
            table_obj = SQLModel.metadata.tables[t]
            stmt = select(func.count()).select_from(table_obj)
            result = await self._session.execute(stmt)
            count = result.scalar()

            def get_cols(c): return inspect(c).get_columns(t)
            async with self._engine.begin() as conn:
                columns = await conn.run_sync(get_cols)

            stats[t] = {"rows": count, "columns": len(columns), "column_names": [c["name"] for c in columns]}

        table = Table(title="Database Statistics", box=box.ROUNDED, show_lines=True)
        table.add_column("Table", style="cyan")
        table.add_column("Rows", style="green")
        table.add_column("Columns", style="magenta")
        table.add_column("Column Names", style="yellow")
        for t, s in stats.items():
            table.add_row(t, str(s["rows"]), str(s["columns"]), ", ".join(s["column_names"]))
        console.print(table)
        return stats

    @_ensure_session
    async def print_all_documents(self, limit=10, columns: list[str] | None = None):
        MAX_COL_WIDTH = 50  # max width for any column

        def truncate_str(s: str, max_len=MAX_COL_WIDTH):
            if s is None:
                return "-"
            s = str(s)
            return s if len(s) <= max_len else s[:max_len-3] + "..."

        stmt = select(Document).order_by(Document.domain_name, Document.fetched_path).limit(limit)
        result = await self._session.execute(stmt)
        docs = result.scalars().all()
        if not docs:
            console.print(Panel("[yellow]No documents found.[/yellow]", title="Info"))
            return []

        table_columns = columns or list(SQLModel.metadata.tables["document"].c.keys())
        table = Table(title=f"Document (limit={limit})", box=box.ROUNDED, expand=True)
        for c in table_columns:
            table.add_column(c, overflow="ellipsis", no_wrap=True, max_width=MAX_COL_WIDTH)

        for d in docs:
            table.add_row(*[truncate_str(getattr(d, c)) for c in table_columns])

        console.print(table)
        return docs

    @_ensure_session
    async def get_documents_where(self, *filters, limit=None):
        stmt = select(Document).where(*filters)
        if limit:
            stmt = stmt.limit(limit)
        result = await self._session.execute(stmt)
        return result.scalars().all()

    @_ensure_session
    async def get_document(self, domain_name: str, fetched_path: str):
        stmt = select(Document).where(Document.domain_name == domain_name, Document.fetched_path == fetched_path)
        r = await self._session.execute(stmt)
        return r.scalars().first()

    @_ensure_session
    async def get_documents_younger_than(self, days=0, hours=0, minutes=0):
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(days=days, hours=hours, minutes=minutes)
        return await self.get_documents_where(Document.uploaded >= cutoff)

    @_ensure_session
    async def does_document_exist(self, domain_name: str, fetched_path: str):
        stmt = select(Document).where(Document.domain_name == domain_name, Document.fetched_path == fetched_path)
        r = await self._session.execute(stmt)
        return r.scalars().first() is not None

    @_ensure_session
    async def create_document(self, domain_name: str, fetched_path: str, title: str, uploaded: datetime | None):
        exists = await self.does_document_exist(domain_name, fetched_path)
        if exists:
            console.print(Panel(f"[yellow]Document {domain_name}{fetched_path} already exists[/yellow]", title="Skipped"))
            return False
        doc = Document(domain_name=domain_name, fetched_path=fetched_path, title=title, uploaded=uploaded)
        self._session.add(doc)
        await self._session.flush()
        console.print(Panel(f"[green]Created document {domain_name}{fetched_path}[/green]", title="Created"))
        return True

    @_ensure_session
    async def upsert_document(self, document: Document):
        stmt = select(Document).where(Document.domain_name == document.domain_name, Document.fetched_path == document.fetched_path)
        r = await self._session.execute(stmt)
        existing = r.scalars().first()
        if existing:
            for k, v in document.dict(exclude_unset=True).items():
                setattr(existing, k, v)
            self._session.add(existing)
            console.print(Panel(f"[cyan]Updated document {document.domain_name}{document.fetched_path}[/cyan]", title="Updated"))
        else:
            self._session.add(document)
            console.print(Panel(f"[green]Inserted document {document.domain_name}{document.fetched_path}[/green]", title="Inserted"))
        await self._session.flush()

    @_ensure_session
    async def upsert_documents_batch(self, documents: list):
        if not documents:
            return 0, 0  # inserted, updated

        keys = [(d.domain_name, d.fetched_path) for d in documents]

        stmt = select(Document).where(
            tuple_(Document.domain_name, Document.fetched_path).in_(keys)
        )
        result = await self._session.execute(stmt)
        existing_docs = { (d.domain_name, d.fetched_path): d for d in result.scalars().all() }

        inserted, updated = 0, 0

        for doc in documents:
            key = (doc.domain_name, doc.fetched_path)
            if key in existing_docs:
                existing = existing_docs[key]
                for k, v in doc.dict(exclude_unset=True).items():
                    setattr(existing, k, v)
                self._session.add(existing)
                updated += 1
            else:
                self._session.add(doc)
                inserted += 1

        await self._session.flush()
        console.print(Panel(f"[green]{inserted} inserted, [cyan]{updated} updated[/cyan][/green]", title="Batch Upsert"))
        return inserted, updated


database_pg = _Database(settings.DATABASE.DSN)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--stats", action="store_true")
    parser.add_argument("--dropall", action="store_true")
    parser.add_argument("--createdb", action="store_true")
    parser.add_argument("--listdocs", action="store_true")
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--columns", type=str, default=None,
                        help="Comma-separated list of columns to display when listing documents")
    args = parser.parse_args()

    async with database_pg as db:
        if args.stats:
            console.rule("[bold yellow]DB Statistics[/bold yellow]")
            await db.get_db_stats()
            console.print("[green]DB statistics displayed successfully[/green]\n")

        if args.dropall:
            console.rule("[bold red]Dropping All Tables[/bold red]")
            dropped = await db.drop_db_and_tables()
            console.print(f"[red]{dropped} tables dropped[/red]\n")

        if args.createdb:
            console.rule("[bold green]Creating Tables[/bold green]")
            await db.create_db_and_tables()
            console.print("[green]Tables created successfully[/green]\n")

        if args.listdocs:
            console.rule("[bold cyan]Listing Documents[/bold cyan]")
            cols = [c.strip() for c in args.columns.split(",")] if args.columns else None
            docs = await db.print_all_documents(limit=args.limit, columns=cols)
            console.print(f"[green]{len(docs)} documents listed[/green]\n")


if __name__ == "__main__":
    asyncio.run(main())
