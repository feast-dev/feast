# Copyright 2024 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import io

import pytest


def test_validate_image_format_raises_when_pillow_missing(monkeypatch):
    from feast import image_utils

    monkeypatch.setattr(image_utils, "_pillow_available", False)

    with pytest.raises(ImportError, match="Pillow is required"):
        image_utils.validate_image_format(b"anything")


def test_get_image_metadata_raises_when_pillow_missing(monkeypatch):
    from feast import image_utils

    monkeypatch.setattr(image_utils, "_pillow_available", False)

    with pytest.raises(ImportError, match="Pillow is required"):
        image_utils.get_image_metadata(b"anything")


def test_image_helpers_work_with_pillow_only(monkeypatch):
    Image = pytest.importorskip("PIL.Image")
    from feast import image_utils

    # Pillow is installed, but the embedding dependencies (torch, timm,
    # scikit-learn) are treated as missing.
    monkeypatch.setattr(image_utils, "_image_dependencies_available", False)

    buffer = io.BytesIO()
    Image.new("RGB", (4, 3)).save(buffer, format="PNG")
    image_bytes = buffer.getvalue()

    assert image_utils.validate_image_format(image_bytes) is True
    assert image_utils.get_image_metadata(image_bytes)["width"] == 4


def test_image_feature_extractor_still_requires_all_dependencies(monkeypatch):
    from feast import image_utils

    monkeypatch.setattr(image_utils, "_image_dependencies_available", False)

    with pytest.raises(
        ImportError, match="Image processing dependencies are not installed"
    ):
        image_utils.ImageFeatureExtractor()
