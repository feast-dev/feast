import importlib
from types import ModuleType


def get_torch() -> ModuleType:
    """
    Return the torch module if available, else raise a friendly error.

    Torch is imported on the first call, not with this module: it is slow to
    load, and most Feast commands never use it.
    """
    try:
        return importlib.import_module("torch")
    except Exception as e:
        # Not only ImportError: a missing CUDA library can raise others.
        raise ImportError(
            "Torch is not available or failed to import.\n"
            "Original error:\n"
            f"{e}\n\n"
            "If you are on a CPU-only system, make sure you install the CPU-only torch wheel:\n"
            "  pip install torch torchvision -f https://download.pytorch.org/whl/cpu\n"
            "Or check your CUDA installation if using GPU torch.\n"
        ) from e
