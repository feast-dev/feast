import pytest

from feast.context.errors import (
    TokenizerLoadError,
    TokenizerNotFoundError,
    TokenizerUnavailableError,
)
from feast.context.tokenizer import (
    ApproximateTokenizer,
    Cl100kBaseTokenizer,
    HuggingFaceTokenizer,
    O200kBaseTokenizer,
    TiktokenTokenizer,
    Tokenizer,
    TokenizerName,
    get_tokenizer,
)
from feast.errors import FeastInvalidBaseClass


class FakeTokenizer:
    """Named like a tokenizer, but not a Tokenizer subclass."""


class WordTokenizer(Tokenizer):
    """Counts words and nothing more, so cutting falls back to search."""

    @property
    def name(self) -> str:
        return "words"

    def count_tokens(self, text: str) -> int:
        return len(text.split())


class TestApproximateTokenizer:
    @pytest.mark.parametrize(
        "text, expected",
        [
            ("abcdefgh", 2),
            ("abcde", 2),  # partial tokens round up
            ("", 0),
            ("a" * 100_000, 25_000),
        ],
    )
    def test_counts_four_characters_per_token(self, text, expected):
        assert ApproximateTokenizer().count_tokens(text) == expected

    def test_chars_per_token_is_configurable(self):
        assert ApproximateTokenizer(chars_per_token=2).count_tokens("abcd") == 2

    @pytest.mark.parametrize("chars_per_token", [0, -1])
    def test_rejects_non_positive_chars_per_token(self, chars_per_token):
        with pytest.raises(ValueError):
            ApproximateTokenizer(chars_per_token=chars_per_token)


class TestTiktokenTokenizer:
    @pytest.mark.parametrize(
        "encoding", [TokenizerName.CL100K_BASE.value, TokenizerName.O200K_BASE.value]
    )
    def test_counts_tokens_for_supported_encodings(self, encoding):
        pytest.importorskip("tiktoken")
        tokenizer = TiktokenTokenizer(encoding)
        assert tokenizer.name == encoding
        assert tokenizer.count_tokens("Hello world") == 2
        assert tokenizer.count_tokens("") == 0
        # Unicode and long text: exact counts are the encoding's business, but
        # neither may crash or come back empty.
        assert tokenizer.count_tokens("北京の天気") > 0
        assert tokenizer.count_tokens("word " * 10_000) >= 10_000

    def test_special_token_text_is_counted_not_rejected(self):
        pytest.importorskip("tiktoken")
        tokenizer = Cl100kBaseTokenizer()
        assert tokenizer.count_tokens("<|endoftext|> appears in this review") > 0

    def test_unknown_encoding_raises(self):
        pytest.importorskip("tiktoken")
        with pytest.raises(TokenizerNotFoundError):
            TiktokenTokenizer("no_such_encoding")


class TestPrefixAndSuffix:
    def test_the_estimate_keeps_whole_tokens_of_characters(self):
        tokenizer = ApproximateTokenizer()
        assert tokenizer.prefix("abcdefghij", 2) == "abcdefgh"
        assert tokenizer.suffix("abcdefghij", 2) == "cdefghij"

    def test_text_that_fits_comes_back_whole(self):
        assert ApproximateTokenizer().prefix("abcde", 2) == "abcde"
        assert WordTokenizer().suffix("one two", 2) == "one two"

    @pytest.mark.parametrize("tokenizer", [ApproximateTokenizer(), WordTokenizer()])
    def test_zero_tokens_keep_nothing(self, tokenizer):
        assert tokenizer.prefix("one two", 0) == ""
        assert tokenizer.suffix("one two", 0) == ""

    def test_a_tokenizer_that_only_counts_is_cut_by_search(self):
        tokenizer = WordTokenizer()
        assert tokenizer.prefix("one two three", 2) == "one two "
        assert tokenizer.suffix("one two three", 2) == " two three"

    def test_empty_text_stays_empty(self):
        assert WordTokenizer().prefix("", 3) == ""
        assert WordTokenizer().suffix("", 3) == ""

    @pytest.mark.parametrize("cut", ["prefix", "suffix"])
    def test_rejects_negative_max_tokens(self, cut):
        with pytest.raises(ValueError, match="max_tokens"):
            getattr(ApproximateTokenizer(), cut)("abcd", -1)

    @pytest.mark.parametrize(
        "encoding", [TokenizerName.CL100K_BASE.value, TokenizerName.O200K_BASE.value]
    )
    def test_tiktoken_cuts_on_token_boundaries(self, encoding):
        pytest.importorskip("tiktoken")
        tokenizer = TiktokenTokenizer(encoding)
        assert tokenizer.prefix("Hello world", 1) == "Hello"
        assert tokenizer.suffix("Hello world", 1) == " world"

    @pytest.mark.parametrize(
        "encoding", [TokenizerName.CL100K_BASE.value, TokenizerName.O200K_BASE.value]
    )
    def test_tiktoken_cuts_never_split_a_character(self, encoding):
        pytest.importorskip("tiktoken")
        tokenizer = TiktokenTokenizer(encoding)
        # Both encodings spell some of these characters over several tokens.
        text = "Watched 北京の天気 and 龘 twice 👩‍👩‍👧‍👦, then <|endoftext|> in Ελληνικά 🦜"
        total = tokenizer.count_tokens(text)
        for max_tokens in range(total + 1):
            start = tokenizer.prefix(text, max_tokens)
            end = tokenizer.suffix(text, max_tokens)
            # A split character would decode to U+FFFD and match neither.
            assert text.startswith(start) and text.endswith(end)
            assert tokenizer.count_tokens(start) <= max_tokens
            assert tokenizer.count_tokens(end) <= max_tokens
        assert tokenizer.prefix(text, total) == text


class TestTiktokenEncodings:
    @pytest.fixture
    def encodes(self, monkeypatch):
        """The texts tiktoken actually encodes, on a tokenizer of its own."""
        pytest.importorskip("tiktoken")
        tokenizer = TiktokenTokenizer(TokenizerName.CL100K_BASE.value)
        encoded = []
        real = TiktokenTokenizer._encode_uncached

        def record(self, text):
            encoded.append(len(text))
            return real(self, text)

        monkeypatch.setattr(TiktokenTokenizer, "_encode_uncached", record)
        return tokenizer, encoded

    def test_cutting_a_long_text_just_counted_does_not_encode_it_again(self, encodes):
        tokenizer, encoded = encodes
        text = "Watched an episode of Breaking Bad. " * 100
        tokens = tokenizer.count_tokens(text)
        start = tokenizer.prefix(text, tokens // 2)
        assert encoded[:2] == [len(text), len(start)]  # the text, then the piece

    def test_short_texts_are_not_remembered(self, encodes):
        tokenizer, encoded = encodes
        tokenizer.count_tokens("Hello world")
        tokenizer.count_tokens("Hello world")
        assert encoded == [11, 11]

    def test_very_long_texts_are_not_remembered(self, encodes):
        # Holding their tokens between renders would cost megabytes.
        tokenizer, encoded = encodes
        text = "word " * 20_000
        tokenizer.count_tokens(text)
        tokenizer.count_tokens(text)
        assert encoded == [len(text), len(text)]


#: Mixes multi-byte characters in, so cuts can fall inside one.
HF_TEXT = "Watched an episode of Breaking Bad, héllo 你好 🙂, then slept."


@pytest.fixture(scope="module")
def hf_model(tmp_path_factory):
    """A small byte-level BPE tokenizer saved locally, so nothing downloads."""
    pytest.importorskip("transformers")
    from tokenizers import Tokenizer as Backend
    from tokenizers import decoders, models, pre_tokenizers, processors, trainers
    from transformers import PreTrainedTokenizerFast

    backend = Backend(models.BPE())
    backend.pre_tokenizer = pre_tokenizers.ByteLevel(add_prefix_space=False)
    backend.decoder = decoders.ByteLevel()
    backend.train_from_iterator(
        [HF_TEXT] * 10,
        trainers.BpeTrainer(
            vocab_size=300,
            special_tokens=["<s>"],
            initial_alphabet=pre_tokenizers.ByteLevel.alphabet(),
        ),
    )
    # Starts every input with <s>, as many models do.
    backend.post_processor = processors.TemplateProcessing(
        single="<s> $A", special_tokens=[("<s>", backend.token_to_id("<s>"))]
    )
    path = tmp_path_factory.mktemp("hf-tokenizer")
    PreTrainedTokenizerFast(tokenizer_object=backend, bos_token="<s>").save_pretrained(
        path
    )
    return str(path)


class TestHuggingFaceTokenizer:
    def test_counts_the_text_without_the_tokens_a_model_adds(self, hf_model):
        from transformers import AutoTokenizer

        tokenizer = get_tokenizer(f"hf:{hf_model}", fallback=False)
        reference = AutoTokenizer.from_pretrained(hf_model)
        assert isinstance(tokenizer, HuggingFaceTokenizer)
        assert tokenizer.count_tokens(HF_TEXT) == len(reference.encode(HF_TEXT)) - 1

    def test_cuts_fit_and_keep_the_start_or_end(self, hf_model):
        tokenizer = HuggingFaceTokenizer(hf_model)
        for max_tokens in range(tokenizer.count_tokens(HF_TEXT) + 1):
            start = tokenizer.prefix(HF_TEXT, max_tokens)
            end = tokenizer.suffix(HF_TEXT, max_tokens)
            assert HF_TEXT.startswith(start) and HF_TEXT.endswith(end)
            assert tokenizer.count_tokens(start) <= max_tokens
            assert tokenizer.count_tokens(end) <= max_tokens
            # The text starts and ends in ASCII, so one token keeps something.
            assert bool(start) == bool(end) == (max_tokens > 0)

    def test_a_model_that_fails_to_load_raises_rather_than_estimates(self, tmp_path):
        pytest.importorskip("transformers")
        with pytest.raises(TokenizerLoadError):
            get_tokenizer(f"hf:{tmp_path / 'missing'}")


class TestEquality:
    def test_same_name_and_settings_are_equal(self):
        assert ApproximateTokenizer() == ApproximateTokenizer()
        assert len({ApproximateTokenizer(), ApproximateTokenizer()}) == 1

    def test_different_settings_are_not_equal(self):
        assert ApproximateTokenizer() != ApproximateTokenizer(chars_per_token=3)

    def test_same_encoding_from_different_classes_is_equal(self):
        pytest.importorskip("tiktoken")
        assert Cl100kBaseTokenizer() == TiktokenTokenizer(
            TokenizerName.CL100K_BASE.value
        )
        assert Cl100kBaseTokenizer() != O200kBaseTokenizer()


class TestGetTokenizer:
    @pytest.mark.parametrize(
        "name, expected_class",
        [
            (TokenizerName.CL100K_BASE.value, Cl100kBaseTokenizer),
            (TokenizerName.O200K_BASE.value, O200kBaseTokenizer),
            (TokenizerName.APPROXIMATE.value, ApproximateTokenizer),
        ],
    )
    def test_resolves_builtin_names(self, name, expected_class):
        if expected_class is not ApproximateTokenizer:
            pytest.importorskip("tiktoken")
        assert isinstance(get_tokenizer(name), expected_class)

    def test_resolves_a_class_path(self):
        tokenizer = get_tokenizer("feast.context.tokenizer.ApproximateTokenizer")
        assert isinstance(tokenizer, ApproximateTokenizer)

    def test_rejects_a_class_path_that_is_not_a_tokenizer(self):
        with pytest.raises(FeastInvalidBaseClass):
            get_tokenizer("tests.unit.context.test_tokenizer.FakeTokenizer")

    def test_rejects_a_path_that_is_not_a_tokenizer_class_name(self):
        with pytest.raises(TokenizerNotFoundError):
            get_tokenizer("feast.repo_config.RepoConfig")

    def test_unknown_name_raises_with_builtin_names(self):
        with pytest.raises(TokenizerNotFoundError, match="cl100k_base"):
            get_tokenizer("gpt-42")

    def test_builds_once_and_caches(self):
        assert get_tokenizer("approximate") is get_tokenizer("  approximate  ")

    def test_accepts_enum_member_and_equivalent_string(self):
        assert get_tokenizer(TokenizerName.APPROXIMATE) is get_tokenizer("approximate")

    def test_tokenizer_instance_passes_through(self):
        tokenizer = ApproximateTokenizer()
        assert get_tokenizer(tokenizer) is tokenizer

    @pytest.mark.parametrize("name", ["   ", None])
    def test_rejects_invalid_names(self, name):
        with pytest.raises(TypeError):
            get_tokenizer(name)


class TestFallback:
    def test_falls_back_to_estimate_without_tiktoken(self, no_tiktoken, caplog):
        tokenizer = get_tokenizer(TokenizerName.CL100K_BASE)

        assert isinstance(tokenizer, ApproximateTokenizer)
        assert tokenizer.count_tokens("abcdefgh") == 2
        # The shared instance, so budgets that fell back stay comparable.
        assert tokenizer is get_tokenizer(TokenizerName.APPROXIMATE)
        assert any("tiktoken" in record.message for record in caplog.records)

    def test_fallback_disabled_raises(self, no_tiktoken):
        with pytest.raises(TokenizerUnavailableError, match=r"feast\[llm-openai\]"):
            get_tokenizer(TokenizerName.CL100K_BASE, fallback=False)
