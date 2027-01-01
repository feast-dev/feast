from unittest.mock import MagicMock

import torch
from transformers import PreTrainedModel, PreTrainedTokenizer


class MockTokenizer(PreTrainedTokenizer):
    """Mock tokenizer for testing."""

    def __init__(self):
        self._vocab = {"[PAD]": 0, "[UNK]": 1, "[CLS]": 2, "[SEP]": 3}
        self._vocab_size = 1000
        self._pad_token = "[PAD]"
        self._pad_token_id = 0
        self.model_max_length = 512
        self.padding_side = "right"
        self.truncation_side = "right"
        super().__init__()

    def encode(self, text, **kwargs):
        return [1, 2, 3]  # Mock token IDs

    def decode(self, ids, **kwargs):
        return "decoded text"

    def get_vocab(self):
        """Returns the vocabulary as a dictionary of token to index."""
        return self._vocab.copy()

    @property
    def vocab_size(self):
        return self._vocab_size

    @property
    def pad_token(self):
        return self._pad_token

    @property
    def pad_token_id(self):
        return self._pad_token_id

    def _tokenize(self, text, **kwargs):
        # Simple whitespace tokenizer for testing
        return text.split()

    def _convert_token_to_id(self, token):
        # Return 0 for pad, 1 for unk, 2 for cls, 3 for sep, else 4
        return self._vocab.get(token, 4)


class MockModel(PreTrainedModel):
    """Mock model for testing."""

    def __init__(self, config=None):
        if config is None:
            from transformers import PretrainedConfig

            config = PretrainedConfig()
            config.hidden_size = 768
        super().__init__(config)
        self.config = config
        self.dummy_param = torch.nn.Parameter(torch.zeros(1))
        self._modules = {}  # Required for nn.Module
        self._device = torch.device("cpu")  # Internal device storage

    @property
    def device(self):
        return self._device

    def forward(self, **kwargs):
        return MagicMock(
            last_hidden_state=torch.randn(1, 8, 8)
        )  # Match the retrieval_vector_size=8 from config
