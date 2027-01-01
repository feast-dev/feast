import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Optional

import pandas as pd

# Han and Japanese kana are written without spaces between words: count each
# character as one word, otherwise a whole paragraph is a single "word".
_UNSPACED = "\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff"
_WORD_RE = re.compile(f"[{_UNSPACED}]|[^\\s{_UNSPACED}]+")


@dataclass
class ChunkingConfig:
    chunk_size: int = 100
    chunk_overlap: int = 20
    min_chunk_size: int = 20
    max_chunk_chars: Optional[int] = 500


class BaseChunker(ABC):
    """
    Abstract base class for document chunking.

    Subclasses implement load_parse_and_chunk() with their own:
    - Loading logic
    - Parsing logic
    - Chunking strategy
    """

    def __init__(self, config: Optional[ChunkingConfig] = None):
        self.config = config or ChunkingConfig()

    @abstractmethod
    def load_parse_and_chunk(
        self,
        source: Any,
        source_id: str,
        source_column: str,
        source_type: Optional[str] = None,
    ) -> list[dict]:
        """
        Load, parse, and chunk a document.

        Args:
            source: File path, raw text, bytes, etc.
            source_id: Document identifier.
            source_type: Optional type hint.
            source_column: The column containing the document sources.

        Returns:
            List of chunk dicts with keys:
                - chunk_id: str
                - original_id: str
                - text: str
                - chunk_index: int
                - (any additional metadata)
        """
        pass

    def chunk_dataframe(
        self,
        df: pd.DataFrame,
        id_column: str,
        source_column: str,
        type_column: Optional[str] = None,
    ) -> pd.DataFrame:
        """
        Chunk all documents in a DataFrame.

        Args:
            df: The DataFrame containing the documents to chunk.
            id_column: The column containing the document IDs.
            source_column: The column containing the document sources.
            type_column: The column containing the document types.
        """

        all_chunks = []
        for row in df.itertuples(index=False):
            chunks = self.load_parse_and_chunk(
                getattr(row, source_column),
                str(getattr(row, id_column)),
                source_column,
                getattr(row, type_column) if type_column else None,
            )
            all_chunks.extend(chunks)

        if not all_chunks:
            return pd.DataFrame(
                columns=["chunk_id", "original_id", source_column, "chunk_index"]
            )
        return pd.DataFrame(all_chunks)


class TextChunker(BaseChunker):
    """Default chunker for plain text. Chunks by word count."""

    def load_parse_and_chunk(
        self,
        source: Any,
        source_id: str,
        source_column: str,
        source_type: Optional[str] = None,
    ) -> list[dict]:
        # Load
        text = self._load(source)

        # Chunk by words
        return self._chunk_by_words(text, source_id, source_column)

    def _load(self, source: Any) -> str:
        from pathlib import Path

        # A missing text is not a document that says "None" or "nan".
        if pd.api.types.is_scalar(source) and pd.isna(source):
            return ""
        if isinstance(source, Path) and source.exists():
            return Path(source).read_text(encoding="utf-8")
        if isinstance(source, str):
            if source.endswith(".txt") and Path(source).exists():
                return Path(source).read_text(encoding="utf-8")
        return str(source)

    def _chunk_by_words(
        self, text: str, source_id: str, source_column: str
    ) -> list[dict]:
        words = self._word_spans(text)
        chunks: list[dict] = []

        if self.config.chunk_size <= self.config.chunk_overlap:
            raise ValueError(
                f"chunk_overlap ({self.config.chunk_overlap}) must be less than "
                f"chunk_size ({self.config.chunk_size})"
            )
        if self.config.chunk_size < self.config.min_chunk_size:
            raise ValueError(
                f"min_chunk_size ({self.config.min_chunk_size}) must not be greater "
                f"than chunk_size ({self.config.chunk_size})"
            )

        start = 0
        hit_char_limit = False
        while start < len(words):
            window_end = min(start + self.config.chunk_size, len(words))
            end = self._fit_to_max_chars(words, start, window_end)

            # Words left over after a chunk was shortened are not in any other
            # chunk, so min_chunk_size must not drop them. It must not drop the
            # first chunk either, or a short document would be lost.
            hit_char_limit = hit_char_limit or end < window_end
            if (
                chunks
                and end - start < self.config.min_chunk_size
                and not hit_char_limit
            ):
                break

            # Slice the original text so unspaced scripts are not split by spaces.
            chunk_text = " ".join(text[words[start][0] : words[end - 1][1]].split())
            chunks.append(
                {
                    "chunk_id": f"{source_id}_{len(chunks)}",
                    "original_id": source_id,
                    source_column: chunk_text,
                    "chunk_index": len(chunks),
                }
            )

            if end == len(words):
                break

            # Scale the overlap down with a shortened chunk, so that it cannot
            # take up the whole chunk and stop the window from advancing.
            overlap = self.config.chunk_overlap
            if end < window_end:
                overlap = overlap * (end - start) // self.config.chunk_size
            start = end - overlap
            # Leave room for the next word, so every chunk adds new text.
            while self._fit_to_max_chars(words, start, end + 1) <= end:
                start += 1

        return chunks

    def _word_spans(self, text: str) -> list[tuple[int, int]]:
        """Return the (start, end) of each word, splitting any over max_chunk_chars."""
        max_chars = self.config.max_chunk_chars
        spans: list[tuple[int, int]] = []
        for match in _WORD_RE.finditer(text):
            start, end = match.span()
            size = max_chars or end - start
            spans.extend((i, min(i + size, end)) for i in range(start, end, size))
        return spans

    def _fit_to_max_chars(
        self, words: list[tuple[int, int]], start: int, end: int
    ) -> int:
        """Return the largest end for which words[start:end] fits in max_chunk_chars."""
        max_chars = self.config.max_chunk_chars
        if not max_chars:
            return end

        length = 0
        for i in range(start, end):
            word_start, word_end = words[i]
            # Any whitespace between two words becomes a single space.
            if i > start and word_start > words[i - 1][1]:
                length += 1
            length += word_end - word_start
            if length > max_chars:
                return i
        return end
