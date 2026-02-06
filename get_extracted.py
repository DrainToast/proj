from dynaconf import Dynaconf
import asyncio
from pydantic import BaseModel
import spacy
import numpy as np

settings = Dynaconf(settings_files=["config.json"])

class Quote(BaseModel):
    left_span: str
    right_span: str
    quote_span: str

class _Extract:
    def __init__(self) -> None:
        self._model = ""
        self._quote_distance = settings.EXTRACT.QUOTES.WORD_SPAN_DISTANCE

    async def _extract_batch(self, texts: list[str]):
        for text in texts:
            self.get_quotes(text)

    async def get_quotes(self, text: str) -> list[Quote]:




