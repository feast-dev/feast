"""Tokenizers and how a name resolves to one.

Resolution follows the same convention as online store types in
``repo_config``: a built-in name maps to a class path, ``hf:`` names a Hugging
Face tokenizer by model id or local path, and anything else is itself the
fully-qualified path of a :class:`Tokenizer` subclass with a no-argument
constructor::

    TokenBudget(max_tokens=4096, tokenizer="hf:meta-llama/Llama-3.1-8B")
    TokenBudget(max_tokens=4096, tokenizer="cl100k_base")
    TokenBudget(max_tokens=4096, tokenizer="my_pkg.tokenizers.LlamaTokenizer")
"""

import logging
import math
from abc import ABC, abstractmethod
from enum import Enum
from functools import lru_cache
from typing import Any, Callable, Mapping, Union

from feast.context.errors import (
    TokenizerLoadError,
    TokenizerNotFoundError,
    TokenizerUnavailableError,
)
from feast.errors import FeastInvalidBaseClass
from feast.importer import import_class

logger = logging.getLogger(__name__)

#: Average characters per token for English prose.
DEFAULT_CHARS_PER_TOKEN = 4

#: Quoted in error messages when tiktoken is missing.
TIKTOKEN_INSTALL_HINT = "the llm-openai extra (feast[llm-openai])"

#: Quoted in error messages when transformers is missing.
HUGGINGFACE_INSTALL_HINT = "the llm-hf extra (feast[llm-hf])"

#: Starts a tokenizer name that is a Hugging Face model id or local path.
HUGGINGFACE_PREFIX = "hf:"

#: How many recent texts a tiktoken tokenizer keeps the tokens of, and the
#: lengths worth it: shorter ones encode cheaply, and longer ones would hold
#: megabytes between renders.
_REMEMBERED_ENCODINGS = 8
_MIN_REMEMBERED_CHARS = 1024
_MAX_REMEMBERED_CHARS = 64_000


class TokenizerName(str, Enum):
    """Built-in tokenizer names."""

    #: GPT-4, GPT-3.5-turbo, text-embedding-3-*.
    CL100K_BASE = "cl100k_base"
    #: GPT-4o and the o-series models.
    O200K_BASE = "o200k_base"
    #: Character estimate; no third-party dependency.
    APPROXIMATE = "approximate"


TOKENIZER_CLASS_FOR_TYPE = {
    TokenizerName.CL100K_BASE.value: "feast.context.tokenizer.Cl100kBaseTokenizer",
    TokenizerName.O200K_BASE.value: "feast.context.tokenizer.O200kBaseTokenizer",
    TokenizerName.APPROXIMATE.value: "feast.context.tokenizer.ApproximateTokenizer",
}


class Tokenizer(ABC):
    """Counts the tokens a model would consume for a piece of text.

    Implementations must be stateless and thread-safe: one instance per name is
    shared across every :class:`TokenBudget`. A third-party subclass needs a
    no-argument constructor and a class name ending in ``Tokenizer``, which is
    what resolution by class path looks for.

    Two tokenizers that count identically compare equal, so budgets built from
    the same name are interchangeable as dict keys and set members.

    Cutting text to a token count works on ``count_tokens`` alone, by search. A
    tokenizer that can encode should override ``_prefix`` and ``_suffix`` to cut
    in one pass.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Identifier reported in budgets and logs."""

    @abstractmethod
    def count_tokens(self, text: str) -> int:
        """Number of tokens in ``text``. Returns 0 for the empty string."""

    def prefix(self, text: str, max_tokens: int) -> str:
        """The longest start of ``text`` costing at most ``max_tokens``.

        ``text`` itself when it already fits. Where adding text can lower the
        count, the start returned fits but a longer one might too.
        """
        _check_max_tokens(max_tokens)
        return self._prefix(text, max_tokens)

    def suffix(self, text: str, max_tokens: int) -> str:
        """The longest end of ``text`` costing at most ``max_tokens``.

        ``text`` itself when it already fits. Where adding text can lower the
        count, the end returned fits but a longer one might too.
        """
        _check_max_tokens(max_tokens)
        return self._suffix(text, max_tokens)

    def _prefix(self, text: str, max_tokens: int) -> str:
        if self.count_tokens(text) <= max_tokens:
            return text
        kept = _longest_fitting(
            len(text), lambda length: self.count_tokens(text[:length]) <= max_tokens
        )
        return text[:kept]

    def _suffix(self, text: str, max_tokens: int) -> str:
        if self.count_tokens(text) <= max_tokens:
            return text
        kept = _longest_fitting(
            len(text),
            lambda length: self.count_tokens(text[len(text) - length :]) <= max_tokens,
        )
        return text[len(text) - kept :]

    def _identity(self) -> tuple[object, ...]:
        """Whatever makes two instances count the same way."""
        return (self.name,)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Tokenizer) and self._identity() == other._identity()

    def __hash__(self) -> int:
        return hash(self._identity())

    def __repr__(self) -> str:
        return f"{type(self).__name__}(name={self.name!r})"


class ApproximateTokenizer(Tokenizer):
    """Character-count estimate used when no real tokenizer is available.

    Counts ``ceil(len(text) / chars_per_token)``: close enough for budgeting,
    not for exact context-window arithmetic. Code and non-Latin scripts drift
    furthest from the ratio.
    """

    def __init__(self, chars_per_token: int = DEFAULT_CHARS_PER_TOKEN) -> None:
        if chars_per_token <= 0:
            raise ValueError(
                f"chars_per_token must be positive, got {chars_per_token}."
            )
        self._chars_per_token = chars_per_token

    @property
    def name(self) -> str:
        return TokenizerName.APPROXIMATE.value

    @property
    def chars_per_token(self) -> int:
        return self._chars_per_token

    def count_tokens(self, text: str) -> int:
        return math.ceil(len(text) / self._chars_per_token)

    def _prefix(self, text: str, max_tokens: int) -> str:
        return text[: max_tokens * self._chars_per_token]

    def _suffix(self, text: str, max_tokens: int) -> str:
        return text[max(len(text) - max_tokens * self._chars_per_token, 0) :]

    def _identity(self) -> tuple[object, ...]:
        return (self.name, self._chars_per_token)


class TiktokenTokenizer(Tokenizer):
    """Exact token counts from a tiktoken encoding.

    Raises:
        TokenizerUnavailableError: tiktoken is missing or the encoding failed
            to load.
        TokenizerNotFoundError: tiktoken does not know ``encoding_name``.
    """

    def __init__(self, encoding_name: str) -> None:
        self._encoding_name = encoding_name
        self._encoding = _load_tiktoken_encoding(encoding_name)
        self._recent: tuple[tuple[str, list[int]], ...] = ()

    @property
    def name(self) -> str:
        return self._encoding_name

    def count_tokens(self, text: str) -> int:
        if not text:
            return 0
        return len(self._encode(text))

    def _prefix(self, text: str, max_tokens: int) -> str:
        tokens = self._encode(text)
        if len(tokens) <= max_tokens:
            return text
        return self._decode_fitting(tokens, max_tokens, from_end=False)

    def _suffix(self, text: str, max_tokens: int) -> str:
        tokens = self._encode(text)
        if len(tokens) <= max_tokens:
            return text
        return self._decode_fitting(tokens, max_tokens, from_end=True)

    def _encode(self, text: str) -> list[int]:
        """The tokens of ``text``; callers must not change the list returned."""
        if not _MIN_REMEMBERED_CHARS <= len(text) <= _MAX_REMEMBERED_CHARS:
            return self._encode_uncached(text)
        # Cutting a long value encodes it again straight after counting it, and
        # a render counts the same values more than once. Remember the last few
        # by identity; swapping the whole tuple keeps concurrent calls safe, and
        # a lost update only costs an encode.
        recent = self._recent
        for seen, tokens in recent:
            if seen is text:
                return tokens
        tokens = self._encode_uncached(text)
        self._recent = ((text, tokens),) + recent[: _REMEMBERED_ENCODINGS - 1]
        return tokens

    def _encode_uncached(self, text: str) -> list[int]:
        # Feature values are arbitrary text: count a literal "<|endoftext|>"
        # rather than raise, which is tiktoken's default for special tokens.
        return self._encoding.encode(text, disallowed_special=())

    def _decode_fitting(
        self, tokens: list[int], max_tokens: int, from_end: bool
    ) -> str:
        """The text of the first or last ``max_tokens`` of ``tokens``."""
        kept = max_tokens
        while True:
            piece = tokens[len(tokens) - kept :] if from_end else tokens[:kept]
            # A cut can split a character across tokens: drop its stray bytes,
            # so the text is a clean start or end of the original.
            text = self._encoding.decode_bytes(piece).decode("utf-8", errors="ignore")
            # Encoded again on its own, the piece could take more tokens than
            # it held in context; give up the excess and cut again.
            excess = self.count_tokens(text) - max_tokens
            if excess <= 0:
                return text
            kept -= excess


class Cl100kBaseTokenizer(TiktokenTokenizer):
    """cl100k_base, in the no-argument form that resolution by name needs."""

    def __init__(self) -> None:
        super().__init__(TokenizerName.CL100K_BASE.value)


class O200kBaseTokenizer(TiktokenTokenizer):
    """o200k_base, in the no-argument form that resolution by name needs."""

    def __init__(self) -> None:
        super().__init__(TokenizerName.O200K_BASE.value)


class HuggingFaceTokenizer(Tokenizer):
    """Exact token counts from a Hugging Face tokenizer.

    ``name_or_path`` is a model id on the Hugging Face Hub, such as
    ``meta-llama/Llama-3.1-8B``, or a local directory holding a tokenizer.
    Keyword arguments go to ``transformers.AutoTokenizer.from_pretrained``
    unchanged: ``revision`` to pin a version, ``token`` for a gated model, or
    ``local_files_only`` to never download, say. Requires the ``llm-hf`` extra
    (``feast[llm-hf]``).

    Counts leave out the special tokens a model adds around a whole input,
    since a feature value is only part of one.

    Raises:
        TokenizerUnavailableError: transformers is missing.
        TokenizerLoadError: the tokenizer failed to load.
    """

    def __init__(self, name_or_path: str, **from_pretrained_kwargs: Any) -> None:
        self._name_or_path = name_or_path
        self._kwargs = from_pretrained_kwargs
        self._tokenizer = _load_huggingface_tokenizer(
            self.name, name_or_path, from_pretrained_kwargs
        )
        # Fast tokenizers report where each token starts and ends, so a cut
        # needs no search. This one was loaded for this instance alone, so
        # truncation and padding are switched off once, here, rather than on
        # every encode, which would not be safe across threads.
        self._backend: Any = getattr(self._tokenizer, "backend_tokenizer", None)
        if self._backend is not None:
            self._backend.no_truncation()
            self._backend.no_padding()

    @property
    def name(self) -> str:
        return HUGGINGFACE_PREFIX + self._name_or_path

    def count_tokens(self, text: str) -> int:
        if not text:
            return 0
        if self._backend is not None:
            return len(self._backend.encode(text, add_special_tokens=False).ids)
        # verbose=False: a text longer than the model's input limit is only
        # being counted, so the warning about it would be noise.
        return len(
            self._tokenizer.encode(text, add_special_tokens=False, verbose=False)
        )

    def _prefix(self, text: str, max_tokens: int) -> str:
        if self._backend is None:
            return super()._prefix(text, max_tokens)
        return self._cut(text, max_tokens, from_end=False)

    def _suffix(self, text: str, max_tokens: int) -> str:
        if self._backend is None:
            return super()._suffix(text, max_tokens)
        return self._cut(text, max_tokens, from_end=True)

    def _cut(self, text: str, max_tokens: int, from_end: bool) -> str:
        """The first or last ``max_tokens`` tokens of ``text``, as text."""
        offsets = self._backend.encode(text, add_special_tokens=False).offsets
        kept = max_tokens
        while kept > 0:
            if kept >= len(offsets):
                return text
            if from_end:
                piece = text[offsets[len(offsets) - kept][0] :]
            else:
                piece = text[: offsets[kept - 1][1]]
            # Encoded on its own, the piece could take more tokens than it
            # held in context; give up the excess and cut again.
            excess = self.count_tokens(piece) - max_tokens
            if excess <= 0:
                return piece
            kept -= excess
        return ""

    def _identity(self) -> tuple[object, ...]:
        # An access token decides who may download the tokenizer, not how it
        # counts, so it is left out.
        options = sorted(
            (key, repr(value)) for key, value in self._kwargs.items() if key != "token"
        )
        return (self.name, tuple(options))


def _load_huggingface_tokenizer(
    name: str, name_or_path: str, kwargs: Mapping[str, Any]
) -> Any:
    try:
        from transformers import AutoTokenizer
    except ImportError as e:
        raise TokenizerUnavailableError(
            name, f"transformers is not installed ({e})", HUGGINGFACE_INSTALL_HINT
        ) from e

    try:
        return AutoTokenizer.from_pretrained(name_or_path, **kwargs)
    except Exception as e:
        # A model id is typed by hand: a typo, a gated model without access, or
        # no network must not pass quietly as an estimate, so no fallback.
        raise TokenizerLoadError(name, str(e)) from e


def _load_tiktoken_encoding(encoding_name: str) -> Any:
    """Load a tiktoken encoding. tiktoken memoizes these internally."""
    try:
        import tiktoken
    except ImportError as e:
        raise TokenizerUnavailableError(
            encoding_name, f"tiktoken is not installed ({e})", TIKTOKEN_INSTALL_HINT
        ) from e

    try:
        return tiktoken.get_encoding(encoding_name)
    except ValueError as e:
        raise TokenizerNotFoundError(
            encoding_name, tiktoken.list_encoding_names()
        ) from e
    except Exception as e:
        # Encodings download on first use; an offline host fails here.
        raise TokenizerUnavailableError(
            encoding_name,
            f"tiktoken failed to load the encoding ({e})",
            TIKTOKEN_INSTALL_HINT,
        ) from e


def _check_max_tokens(max_tokens: int) -> None:
    if max_tokens < 0:
        raise ValueError(f"max_tokens must not be negative, got {max_tokens}.")


def _longest_fitting(length: int, fits: Callable[[int], bool]) -> int:
    """Bisect for an ``n`` where ``fits(n)`` holds and ``fits(n + 1)`` does not.

    Assumes ``fits(0)`` holds and ``fits(length)`` does not. The ``n`` found is
    the largest that fits when ``fits`` turns false only once.
    """
    fitting, overflowing = 0, length
    while overflowing - fitting > 1:
        middle = (fitting + overflowing) // 2
        if fits(middle):
            fitting = middle
        else:
            overflowing = middle
    return fitting


#: What callers may pass wherever a tokenizer is expected.
TokenizerSpec = Union[str, TokenizerName, Tokenizer]


def get_tokenizer(
    spec: TokenizerSpec = TokenizerName.APPROXIMATE,
    *,
    fallback: bool = True,
) -> Tokenizer:
    """Resolve ``spec`` to a tokenizer instance.

    A :class:`Tokenizer` passes through; a name is built once, then cached.
    The default is the character estimate, which needs nothing installed but
    only approximates any model's count: name the model's tokenizer when the
    count must be exact.

    Args:
        spec: Tokenizer instance, built-in name, ``hf:`` and a Hugging Face
            model id or path, or the class path of a ``Tokenizer`` subclass
            with a no-argument constructor.
        fallback: On missing dependencies, return
            :class:`ApproximateTokenizer` with a warning instead of raising.
            Set False when exact counts are required.

    Raises:
        TokenizerNotFoundError: ``spec`` is neither a built-in name nor a
            class path ending in ``Tokenizer``.
        TokenizerUnavailableError: the tokenizer cannot be built and
            ``fallback`` is False.
        TokenizerLoadError: a Hugging Face tokenizer failed to load.
    """
    if isinstance(spec, Tokenizer):
        return spec
    name = spec.value if isinstance(spec, TokenizerName) else spec
    if not isinstance(name, str) or not name.strip():
        raise TypeError(f"Tokenizer name must be a non-empty string, got {spec!r}.")

    try:
        return _build_tokenizer(name.strip())
    except TokenizerUnavailableError as e:
        if not fallback:
            raise
        logger.warning(
            "%s Falling back to a character-based estimate; token counts will "
            "be approximate.",
            e,
        )
        # Through the cache, so budgets that fell back still compare equal.
        return _build_tokenizer(TokenizerName.APPROXIMATE.value)


@lru_cache(maxsize=None)
def _build_tokenizer(name: str) -> Tokenizer:
    """Import and instantiate the tokenizer ``name`` refers to."""
    if name.startswith(HUGGINGFACE_PREFIX):
        return HuggingFaceTokenizer(name[len(HUGGINGFACE_PREFIX) :].strip())
    tokenizer_type = TOKENIZER_CLASS_FOR_TYPE.get(name, name)
    if "." not in tokenizer_type or not tokenizer_type.endswith("Tokenizer"):
        raise TokenizerNotFoundError(name, TOKENIZER_CLASS_FOR_TYPE.keys())

    module_name, class_name = tokenizer_type.rsplit(".", 1)
    tokenizer = import_class(module_name, class_name, "Tokenizer")()
    if not isinstance(tokenizer, Tokenizer):
        # import_class checks the base class by name, so an unrelated class
        # called "Tokenizer" gets this far.
        raise FeastInvalidBaseClass(tokenizer_type, "Tokenizer")
    return tokenizer
