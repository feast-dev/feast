import os
import platform
import random
import sqlite3
import sys
import threading
import time
from typing import Any

import numpy as np
import pandas as pd
import pytest
import sqlite_vec
from pandas.testing import assert_frame_equal

from feast import FeatureStore, FeatureView, Field, RepoConfig
from feast.errors import FeatureViewNotFoundException
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import FloatList as FloatListProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig
from feast.torch_wrapper import get_torch
from feast.types import Array, Float32, String, ValueType
from feast.utils import _utc_now
from tests.universal.feature_repos.universal.feature_views import TAGS
from tests.utils.cli_repo_creator import CliRunner, get_example_repo


def test_get_online_features() -> None:
    """
    Test reading from the online store in local mode.
    """
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"),
        "file",
    ) as store:
        # Write some data to two tables
        driver_locations_fv = store.get_feature_view(name="driver_locations")
        customer_profile_fv = store.get_feature_view(name="customer_profile")
        customer_driver_combined_fv = store.get_feature_view(
            name="customer_driver_combined"
        )

        provider = store._get_provider()

        driver_key = EntityKeyProto(
            join_keys=["driver_id"], entity_values=[ValueProto(int64_val=1)]
        )
        provider.online_write_batch(
            config=store.config,
            table=driver_locations_fv,
            data=[
                (
                    driver_key,
                    {
                        "lat": ValueProto(double_val=0.1),
                        "lon": ValueProto(string_val="1.0"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        customer_key = EntityKeyProto(
            join_keys=["customer_id"], entity_values=[ValueProto(string_val="5")]
        )
        provider.online_write_batch(
            config=store.config,
            table=customer_profile_fv,
            data=[
                (
                    customer_key,
                    {
                        "avg_orders_day": ValueProto(float_val=1.0),
                        "name": ValueProto(string_val="John"),
                        "age": ValueProto(int64_val=3),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        customer_key = EntityKeyProto(
            join_keys=["customer_id", "driver_id"],
            entity_values=[ValueProto(string_val="5"), ValueProto(int64_val=1)],
        )
        provider.online_write_batch(
            config=store.config,
            table=customer_driver_combined_fv,
            data=[
                (
                    customer_key,
                    {"trips": ValueProto(int64_val=7)},
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        assert len(store.list_entities()) == 3
        assert len(store.list_entities(tags=TAGS)) == 2

        # Retrieve two features using two keys, one valid one non-existing
        result = store.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[
                {"driver_id": 1, "customer_id": "5"},
                {"driver_id": 1, "customer_id": 5},
            ],
            full_feature_names=False,
        ).to_dict()

        assert "lon" in result
        assert "avg_orders_day" in result
        assert "name" in result
        assert result["driver_id"] == [1, 1]
        assert result["customer_id"] == ["5", "5"]
        assert result["lon"] == ["1.0", "1.0"]
        assert result["avg_orders_day"] == [1.0, 1.0]
        assert result["name"] == ["John", "John"]
        assert result["trips"] == [7, 7]

        tensor_result = store.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[
                {"driver_id": 1, "customer_id": "5"},
                {"driver_id": 1, "customer_id": 5},
            ],
            full_feature_names=False,
        ).to_tensor()

        assert "lon" in tensor_result
        assert "avg_orders_day" in tensor_result
        assert "name" in tensor_result
        assert "trips" in tensor_result
        # Entity values
        torch = get_torch()
        device = "cuda" if torch.cuda.is_available() else "cpu"
        assert torch.equal(
            tensor_result["driver_id"], torch.tensor([1, 1], device=device)
        )
        assert tensor_result["customer_id"] == ["5", "5"]

        # Feature values
        assert tensor_result["lon"] == ["1.0", "1.0"]  # String -> not tensor
        assert torch.equal(
            tensor_result["avg_orders_day"], torch.tensor([1.0, 1.0], device=device)
        )
        assert tensor_result["name"] == ["John", "John"]
        assert torch.equal(tensor_result["trips"], torch.tensor([7, 7], device=device))

        # Ensure features are still in result when keys not found
        result = store.get_online_features(
            features=["customer_driver_combined:trips"],
            entity_rows=[{"driver_id": 0, "customer_id": 0}],
            full_feature_names=False,
        ).to_dict()

        assert "trips" in result

        result = store.get_online_features(
            features=["customer_driver_combined:trips"],
            entity_rows=[{"driver_id": 0, "customer_id": 0}],
            full_feature_names=False,
        ).to_tensor()

        assert "trips" in result
        assert isinstance(result["trips"], torch.Tensor)

        with pytest.raises(KeyError) as excinfo:
            _ = store.get_online_features(
                features=["driver_locations:lon"],
                entity_rows=[{"customer_id": 0}],
                full_feature_names=False,
            ).to_dict()

        error_message = str(excinfo.value)
        assert "Missing join key values for keys:" in error_message
        assert (
            "Missing join key values for keys: ['customer_id', 'driver_id', 'item_id']."
            in error_message
        )
        assert "Provided join_key_values: ['customer_id']" in error_message

        result = store.get_online_features(
            features=["customer_profile_pandas_odfv:on_demand_age"],
            entity_rows=[{"driver_id": 1, "customer_id": "5"}],
            full_feature_names=False,
        ).to_dict()

        assert "on_demand_age" in result
        assert result["driver_id"] == [1]
        assert result["customer_id"] == ["5"]
        assert result["on_demand_age"] == [4]

        # invalid table reference
        with pytest.raises(FeatureViewNotFoundException):
            store.get_online_features(
                features=["driver_locations_bad:lon"],
                entity_rows=[{"driver_id": 1}],
                full_feature_names=False,
            )

        # Create new FeatureStore object with fast cache invalidation
        cache_ttl = 1
        fs_fast_ttl = FeatureStore(
            config=RepoConfig(
                registry=RegistryConfig(
                    path=store.config.registry.path, cache_ttl_seconds=cache_ttl
                ),
                online_store=store.config.online_store,
                project=store.project,
                provider=store.config.provider,
                entity_key_serialization_version=3,
            )
        )

        # Should download the registry and cache it permanently (or until manually refreshed)
        result = fs_fast_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Rename the registry.db so that it cant be used for refreshes
        os.rename(store.config.registry.path, store.config.registry.path + "_fake")

        # Wait for registry to expire
        time.sleep(cache_ttl)

        # Will try to reload registry because it has expired (it will fail because we deleted the actual registry file)
        with pytest.raises(FileNotFoundError):
            fs_fast_ttl.get_online_features(
                features=[
                    "driver_locations:lon",
                    "customer_profile:avg_orders_day",
                    "customer_profile:name",
                    "customer_driver_combined:trips",
                ],
                entity_rows=[{"driver_id": 1, "customer_id": 5}],
                full_feature_names=False,
            ).to_dict()

        # Restore registry.db so that we can see if it actually reloads registry
        os.rename(store.config.registry.path + "_fake", store.config.registry.path)

        # Test if registry is actually reloaded and whether results return
        result = fs_fast_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Create a registry with infinite cache (for users that want to manually refresh the registry)
        fs_infinite_ttl = FeatureStore(
            config=RepoConfig(
                registry=RegistryConfig(
                    path=store.config.registry.path, cache_ttl_seconds=0
                ),
                online_store=store.config.online_store,
                project=store.project,
                provider=store.config.provider,
                entity_key_serialization_version=3,
            )
        )

        # Should return results (and fill the registry cache)
        result = fs_infinite_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Wait a bit so that an arbitrary TTL would take effect
        time.sleep(2)

        # Rename the registry.db so that it cant be used for refreshes
        os.rename(store.config.registry.path, store.config.registry.path + "_fake")

        # TTL is infinite so this method should use registry cache
        result = fs_infinite_ttl.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[{"driver_id": 1, "customer_id": 5}],
            full_feature_names=False,
        ).to_dict()
        assert result["lon"] == ["1.0"]
        assert result["trips"] == [7]

        # Force registry reload (should fail because file is missing)
        with pytest.raises(FileNotFoundError):
            fs_infinite_ttl.refresh_registry()

        # Restore registry.db so that teardown works
        os.rename(store.config.registry.path + "_fake", store.config.registry.path)


def test_get_online_features_milvus() -> None:
    """
    Test reading from the online store in local mode.
    """
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"),
        offline_store="file",
        online_store="milvus",
        apply=False,
        teardown=False,
    ) as store:
        from tests.example_repos.example_feature_repo_1 import (
            all_drivers_feature_service,
            customer,
            customer_driver_combined,
            customer_driver_combined_source,
            customer_profile,
            customer_profile_pandas_odfv,
            customer_profile_source,
            driver,
            driver_locations,
            driver_locations_source,
            item,
            pushed_driver_locations,
            rag_documents_source,
        )

        store.apply(
            [
                driver_locations_source,
                customer_profile_source,
                customer_driver_combined_source,
                rag_documents_source,
                driver,
                customer,
                item,
                driver_locations,
                pushed_driver_locations,
                customer_profile,
                customer_driver_combined,
                # document_embeddings,
                customer_profile_pandas_odfv,
                all_drivers_feature_service,
            ]
        )

        # Write some data to two tables
        driver_locations_fv = store.get_feature_view(name="driver_locations")
        customer_profile_fv = store.get_feature_view(name="customer_profile")
        customer_driver_combined_fv = store.get_feature_view(
            name="customer_driver_combined"
        )

        provider = store._get_provider()

        driver_key = EntityKeyProto(
            join_keys=["driver_id"], entity_values=[ValueProto(int64_val=1)]
        )
        provider.online_write_batch(
            config=store.config,
            table=driver_locations_fv,
            data=[
                (
                    driver_key,
                    {
                        "lat": ValueProto(double_val=0.1),
                        "lon": ValueProto(string_val="1.0"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        customer_key = EntityKeyProto(
            join_keys=["customer_id"], entity_values=[ValueProto(string_val="5")]
        )
        provider.online_write_batch(
            config=store.config,
            table=customer_profile_fv,
            data=[
                (
                    customer_key,
                    {
                        "avg_orders_day": ValueProto(float_val=1.0),
                        "name": ValueProto(string_val="John"),
                        "age": ValueProto(int64_val=3),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        customer_key = EntityKeyProto(
            join_keys=["customer_id", "driver_id"],
            entity_values=[ValueProto(string_val="5"), ValueProto(int64_val=1)],
        )
        provider.online_write_batch(
            config=store.config,
            table=customer_driver_combined_fv,
            data=[
                (
                    customer_key,
                    {"trips": ValueProto(int64_val=7)},
                    _utc_now(),
                    _utc_now(),
                )
            ],
            progress=None,
        )

        assert len(store.list_entities()) == 3
        assert len(store.list_entities(tags=TAGS)) == 2

        # Retrieve two features using two keys, one valid one non-existing
        result = store.get_online_features(
            features=[
                "driver_locations:lon",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_driver_combined:trips",
            ],
            entity_rows=[
                {"driver_id": 1, "customer_id": "5"},
                {"driver_id": 1, "customer_id": 5},
            ],
            full_feature_names=False,
        ).to_dict()

        assert "lon" in result
        assert "avg_orders_day" in result
        assert "name" in result
        assert result["driver_id"] == [1, 1]
        assert result["customer_id"] == ["5", "5"]
        assert result["lon"] == ["1.0", "1.0"]
        assert result["avg_orders_day"] == [1.0, 1.0]
        assert result["name"] == ["John", "John"]
        assert result["trips"] == [7, 7]

        # Ensure features are still in result when keys not found
        result = store.get_online_features(
            features=["customer_driver_combined:trips"],
            entity_rows=[{"driver_id": 0, "customer_id": 0}],
            full_feature_names=False,
        ).to_dict()

        assert "trips" in result

        result = store.get_online_features(
            features=["customer_profile_pandas_odfv:on_demand_age"],
            entity_rows=[{"driver_id": 1, "customer_id": "5"}],
            full_feature_names=False,
        ).to_dict()

        assert "on_demand_age" in result
        assert result["driver_id"] == [1]
        assert result["customer_id"] == ["5"]
        assert result["on_demand_age"] == [4]

        # invalid table reference
        with pytest.raises(FeatureViewNotFoundException):
            store.get_online_features(
                features=["driver_locations_bad:lon"],
                entity_rows=[{"driver_id": 1}],
                full_feature_names=False,
            )


def test_online_to_df():
    """
    Test dataframe conversion. Make sure the response columns and rows are
    the same order as the request.
    """
    driver_ids = [1, 2, 3]
    customer_ids = [4, 5, 6]
    name = "foo"
    lon_multiply = 1.0
    lat_multiply = 0.1
    age_multiply = 10
    avg_order_day_multiply = 1.0

    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        # Write three tables to online store
        driver_locations_fv = store.get_feature_view(name="driver_locations")
        customer_profile_fv = store.get_feature_view(name="customer_profile")
        customer_driver_combined_fv = store.get_feature_view(
            name="customer_driver_combined"
        )
        provider = store._get_provider()

        for d, c in zip(driver_ids, customer_ids):
            """
            driver table:
                                    lon                    lat
                1                   1.0                    0.1
                2                   2.0                    0.2
                3                   3.0                    0.3
            """
            driver_key = EntityKeyProto(
                join_keys=["driver_id"], entity_values=[ValueProto(int64_val=d)]
            )
            provider.online_write_batch(
                config=store.config,
                table=driver_locations_fv,
                data=[
                    (
                        driver_key,
                        {
                            "lat": ValueProto(double_val=d * lat_multiply),
                            "lon": ValueProto(string_val=str(d * lon_multiply)),
                        },
                        _utc_now(),
                        _utc_now(),
                    )
                ],
                progress=None,
            )

            """
            customer table
            customer     avg_orders_day          name        age
                4           4.0                  foo4         40
                5           5.0                  foo5         50
                6           6.0                  foo6         60
            """
            customer_key = EntityKeyProto(
                join_keys=["customer_id"], entity_values=[ValueProto(string_val=str(c))]
            )
            provider.online_write_batch(
                config=store.config,
                table=customer_profile_fv,
                data=[
                    (
                        customer_key,
                        {
                            "avg_orders_day": ValueProto(
                                float_val=c * avg_order_day_multiply
                            ),
                            "name": ValueProto(string_val=name + str(c)),
                            "age": ValueProto(int64_val=c * age_multiply),
                        },
                        _utc_now(),
                        _utc_now(),
                    )
                ],
                progress=None,
            )
            """
            customer_driver_combined table
            customer  driver    trips
                4       1       4
                5       2       10
                6       3       18
            """
            combo_keys = EntityKeyProto(
                join_keys=["customer_id", "driver_id"],
                entity_values=[ValueProto(string_val=str(c)), ValueProto(int64_val=d)],
            )
            provider.online_write_batch(
                config=store.config,
                table=customer_driver_combined_fv,
                data=[
                    (
                        combo_keys,
                        {"trips": ValueProto(int64_val=c * d)},
                        _utc_now(),
                        _utc_now(),
                    )
                ],
                progress=None,
            )

        # Get online features in dataframe
        result_df = store.get_online_features(
            features=[
                "driver_locations:lon",
                "driver_locations:lat",
                "customer_profile:avg_orders_day",
                "customer_profile:name",
                "customer_profile:age",
                "customer_driver_combined:trips",
            ],
            # Reverse the row order
            entity_rows=[
                {"driver_id": d, "customer_id": c}
                for (d, c) in zip(reversed(driver_ids), reversed(customer_ids))
            ],
        ).to_df()
        """
        Construct the expected dataframe with reversed row order like so:
        driver  customer     lon    lat     avg_orders_day      name        age     trips
            3       6        3.0    0.3         6.0             foo6        60       18
            2       5        2.0    0.2         5.0             foo5        50       10
            1       4        1.0    0.1         4.0             foo4        40       4
        """
        df_dict = {
            "driver_id": driver_ids,
            "customer_id": [str(c) for c in customer_ids],
            "lon": [str(d * lon_multiply) for d in driver_ids],
            "lat": [d * lat_multiply for d in driver_ids],
            "avg_orders_day": [c * avg_order_day_multiply for c in customer_ids],
            "name": [name + str(c) for c in customer_ids],
            "age": [c * age_multiply for c in customer_ids],
            "trips": [d * c for (d, c) in zip(driver_ids, customer_ids)],
        }
        # Requested column order
        ordered_column = [
            "driver_id",
            "customer_id",
            "lon",
            "lat",
            "avg_orders_day",
            "name",
            "age",
            "trips",
        ]
        expected_df = pd.DataFrame({k: reversed(v) for (k, v) in df_dict.items()})
        assert_frame_equal(result_df[ordered_column], expected_df)


@pytest.mark.skipif(
    sys.version_info[0:2] != (3, 10) or platform.system() != "Darwin",
    reason="Only works on Python 3.10 and MacOS",
)
def test_sqlite_get_online_documents() -> None:
    """
    Test retrieving documents from the online store in local mode.
    """
    n = 10  # number of samples - note: we'll actually double it
    vector_length = 8
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.vector_enabled = True
        # Write some data to two tables
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")

        provider = store._get_provider()

        item_keys = [
            EntityKeyProto(
                join_keys=["item_id"], entity_values=[ValueProto(string_val=str(i))]
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "Embeddings": ValueProto(
                            float_list_val=FloatListProto(
                                val=np.random.random(
                                    vector_length,
                                )
                            )
                        ),
                        "content": ValueProto(
                            string_val=f"the {i}th sentence with some text"
                        ),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        documents_df = pd.DataFrame(
            {
                "item_id": [str(i) for i in range(n)],
                "Embeddings": [
                    np.random.random(
                        vector_length,
                    )
                    for i in range(n)
                ],
                "content": [f"the {i}th sentence with some text" for i in range(n)],
                "title": [f"Title {i}" for i in range(n)],
                "event_timestamp": [_utc_now() for _ in range(n)],
            }
        )

        print(len(data), documents_df.shape[0])
        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )
        document_table = store._provider._online_store._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' and name like '%_document_embeddings';"
        ).fetchall()

        assert len(document_table) == 1
        document_table_name = document_table[0][0]

        record_count = len(
            store._provider._online_store._conn.execute(
                f"select * from {document_table_name}"
            ).fetchall()
        )
        assert record_count == len(data) * len(document_embeddings_fv.features)
        store.write_to_online_store(
            feature_view_name="document_embeddings",
            df=documents_df,
        )
        record_count = len(
            store._provider._online_store._conn.execute(
                f"select * from {document_table_name}"
            ).fetchall()
        )
        assert record_count == len(data) * len(document_embeddings_fv.features)

        query_embedding = np.random.random(
            vector_length,
        )
        result = store.retrieve_online_documents(
            query=query_embedding,
            top_k=3,
            features=["document_embeddings:Embeddings", "document_embeddings:distance"],
        ).to_dict()

        assert "Embeddings" in result
        assert "distance" in result
        assert len(result["distance"]) == 3


@pytest.mark.skipif(
    sys.version_info[0:2] != (3, 10) or platform.system() != "Darwin",
    reason="Only works on Python 3.10 and MacOS",
)
def test_sqlite_vec_import() -> None:
    db = sqlite3.connect(":memory:")
    db.enable_load_extension(True)
    sqlite_vec.load(db)

    db.execute("""
    create virtual table vec_examples using vec0(
      sample_embedding float[8]
    );
    """)

    db.execute("""
    insert into vec_examples(rowid, sample_embedding)
    values
        (1, '[-0.200, 0.250, 0.341, -0.211, 0.645, 0.935, -0.316, -0.924]'),
        (2, '[0.443, -0.501, 0.355, -0.771, 0.707, -0.708, -0.185, 0.362]'),
        (3, '[0.716, -0.927, 0.134, 0.052, -0.669, 0.793, -0.634, -0.162]'),
        (4, '[-0.710, 0.330, 0.656, 0.041, -0.990, 0.726, 0.385, -0.958]');
    """)

    sqlite_version, vec_version = db.execute(
        "select sqlite_version(), vec_version()"
    ).fetchone()
    print(f"sqlite_version={sqlite_version}, vec_version={vec_version}")

    result = db.execute("""
        select
            rowid,
            distance
        from vec_examples
        where sample_embedding match '[0.890, 0.544, 0.825, 0.961, 0.358, 0.0196, 0.521, 0.175]'
        order by distance
        limit 2;
    """).fetchall()
    result = [(rowid, round(distance, 2)) for rowid, distance in result]
    assert result == [(2, 2.39), (1, 2.39)]


def test_sqlite_hybrid_search() -> None:
    imdb_sample_data = {
        "Rank": {0: 1, 1: 2, 2: 3, 3: 4, 4: 5},
        "Title": {
            0: "Guardians of the Galaxy",
            1: "Prometheus",
            2: "Split",
            3: "Sing",
            4: "Suicide Squad",
        },
        "Genre": {
            0: "Action,Adventure,Sci-Fi",
            1: "Adventure,Mystery,Sci-Fi",
            2: "Horror,Thriller",
            3: "Animation,Comedy,Family",
            4: "Action,Adventure,Fantasy",
        },
        "Description": {
            0: "A group of intergalactic criminals are forced to work together to stop a fanatical warrior from taking control of the universe.",
            1: "Following clues to the origin of mankind, a team finds a structure on a distant moon, but they soon realize they are not alone.",
            2: "Three girls are kidnapped by a man with a diagnosed 23 distinct personalities. They must try to escape before the apparent emergence of a frightful new 24th.",
            3: "In a city of humanoid animals, a hustling theater impresario's attempt to save his theater with a singing competition becomes grander than he anticipates even as its finalists' find that their lives will never be the same.",
            4: "A secret government agency recruits some of the most dangerous incarcerated super-villains to form a defensive task force. Their first mission: save the world from the apocalypse.",
        },
        "Director": {
            0: "James Gunn",
            1: "Ridley Scott",
            2: "M. Night Shyamalan",
            3: "Christophe Lourdelet",
            4: "David Ayer",
        },
        "Actors": {
            0: "Chris Pratt, Vin Diesel, Bradley Cooper, Zoe Saldana",
            1: "Noomi Rapace, Logan Marshall-Green, Michael Fassbender, Charlize Theron",
            2: "James McAvoy, Anya Taylor-Joy, Haley Lu Richardson, Jessica Sula",
            3: "Matthew McConaughey,Reese Witherspoon, Seth MacFarlane, Scarlett Johansson",
            4: "Will Smith, Jared Leto, Margot Robbie, Viola Davis",
        },
        "Year": {0: 2014, 1: 2012, 2: 2016, 3: 2016, 4: 2016},
        "Runtime (Minutes)": {0: 121, 1: 124, 2: 117, 3: 108, 4: 123},
        "Rating": {0: 8.1, 1: 7.0, 2: 7.3, 3: 7.2, 4: 6.2},
        "Votes": {0: 757074, 1: 485820, 2: 157606, 3: 60545, 4: 393727},
        "Revenue (Millions)": {0: 333.13, 1: 126.46, 2: 138.12, 3: 270.32, 4: 325.02},
        "Metascore": {0: 76.0, 1: 65.0, 2: 62.0, 3: 59.0, 4: 40.0},
    }
    df = pd.DataFrame(imdb_sample_data)
    db = sqlite3.connect(":memory:")

    cur = db.cursor()

    cur.execute(
        'create virtual table imdb using fts5(title, description, genre, rating, tokenize="porter unicode61");'
    )
    cur.executemany(
        "insert into imdb (title, description, genre, rating) values (?,?,?,?);",
        df[["Title", "Description", "Genre", "Rating"]].to_records(index=False),
    )
    db.commit()

    query = "Prom"
    res = cur.execute(f"""select title, description, genre, rating, rank
                          from imdb
                          where title MATCH "{query}*"
                          ORDER BY rank
                          limit 5""").fetchall()
    assert len(res) == 1
    assert res[0][0] == "Prometheus"

    q = "(title : the OR of) AND (genre: Action OR Comedy)"
    res_df = pd.read_sql_query(
        f"""
    select
        rowid,
        title,
        description,
        bm25(imdb, 10.0, 5.0)
    from imdb
    where imdb MATCH "{q}"
    ORDER BY bm25(imdb, 10.0, 5.0)
    limit 5
    """,
        db,
    )
    res_df["rowid"].tolist() == [1, 4, 5]
    res_df["title"].tolist() == ["Guardians of the Galaxy", "Sing", "Suicide Squad"]


@pytest.mark.skipif(
    sys.version_info[0:2] != (3, 10),
    reason="Only works on Python 3.10",
)
def test_sqlite_get_online_documents_v2() -> None:
    """Test retrieving documents using v2 method with vector similarity search."""
    n = 10
    vector_length = 8
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.vector_enabled = True
        store.config.entity_key_serialization_version = 3
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")

        provider = store._get_provider()

        # Create test data
        item_keys = [
            EntityKeyProto(
                join_keys=["item_id"], entity_values=[ValueProto(int64_val=i)]
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "Embeddings": ValueProto(
                            float_list_val=FloatListProto(
                                val=[float(x) for x in np.random.random(vector_length)]
                            )
                        ),
                        "content": ValueProto(
                            string_val=f"the {i}th sentence with some text"
                        ),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )

        # Test vector similarity search
        query_embedding = [float(x) for x in np.random.random(vector_length)]
        result = store.retrieve_online_documents_v2(
            features=[
                "document_embeddings:Embeddings",
                "document_embeddings:content",
                "document_embeddings:title",
            ],
            query=query_embedding,
            top_k=3,
        ).to_dict()

        assert "Embeddings" in result
        assert "content" in result
        assert "title" in result
        assert "distance" in result
        assert ["1th sentence with some text" in r for r in result["content"]]
        assert ["Title " in r for r in result["title"]]
        assert len(result["distance"]) == 3


def test_sqlite_get_online_documents_v2_search() -> None:
    """Test retrieving documents using v2 method with key word search"""
    n = 10
    vector_length = 8
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.text_search_enabled = True
        store.config.entity_key_serialization_version = 3
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")

        provider = store._get_provider()

        # Create test data
        item_keys = [
            EntityKeyProto(
                join_keys=["item_id"], entity_values=[ValueProto(int64_val=i)]
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "Embeddings": ValueProto(
                            float_list_val=FloatListProto(
                                val=[float(x) for x in np.random.random(vector_length)]
                            )
                        ),
                        "content": ValueProto(
                            string_val=f"the {i}th sentence with some text"
                        ),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )

        # Test vector similarity search
        # query_embedding = [float(x) for x in np.random.random(vector_length)]
        result = store.retrieve_online_documents_v2(
            features=[
                "document_embeddings:Embeddings",
                "document_embeddings:content",
                "document_embeddings:title",
            ],
            query_string="(content: 5) OR (title: 1) OR (title: 3)",
            top_k=3,
        ).to_dict()

        assert "Embeddings" in result
        assert "content" in result
        assert "title" in result
        assert "distance" in result
        assert ["1th sentence with some text" in r for r in result["content"]]
        assert ["Title " in r for r in result["title"]]
        assert len(result["distance"]) == 2
        assert result["distance"] == [-1.8458267450332642, -1.8458267450332642]


def test_sqlite_get_online_documents_v2_search_is_repeatable() -> None:
    """Every keyword search ranks each stored document once, as last written."""
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.text_search_enabled = True
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")
        provider = store._get_provider()

        def write_document(item_id: int, content: str) -> None:
            provider.online_write_batch(
                config=store.config,
                table=document_embeddings_fv,
                data=[
                    (
                        EntityKeyProto(
                            join_keys=["item_id"],
                            entity_values=[ValueProto(int64_val=item_id)],
                        ),
                        {
                            "content": ValueProto(string_val=content),
                            "title": ValueProto(string_val=f"Title {item_id}"),
                        },
                        _utc_now(),
                        _utc_now(),
                    )
                ],
                progress=None,
            )

        def search(query_string: str) -> list[str]:
            result = store.retrieve_online_documents_v2(
                features=["document_embeddings:content", "document_embeddings:title"],
                query_string=query_string,
                top_k=3,
            ).to_dict()
            return sorted(result["title"])

        # The more often a document repeats the word, the better it ranks.
        write_document(0, "sentence sentence sentence")
        write_document(1, "sentence sentence")
        write_document(2, "sentence")
        write_document(3, "some other text")

        for _ in range(3):
            assert search("sentence") == ["Title 0", "Title 1", "Title 2"]

        write_document(0, "a rewritten document")
        assert search("sentence") == ["Title 1", "Title 2"]
        assert search("rewritten") == ["Title 0"]


def test_sqlite_get_online_documents_v2_search_overlapping_views(monkeypatch) -> None:
    """A search's keyword index is not replaced by a concurrent search on another view."""
    from feast.infra.online_stores import sqlite as sqlite_online_store

    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.text_search_enabled = True
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")
        notes_fv = FeatureView(
            name="notes",
            entities=[store.get_entity("item_id")],
            schema=[
                Field(
                    name="Embeddings",
                    dtype=Array(Float32),
                    vector_index=True,
                    vector_length=8,
                ),
                Field(name="note", dtype=String),
            ],
            source=document_embeddings_fv.batch_source,
            ttl=document_embeddings_fv.ttl,
            online=True,
        )
        provider = store._get_provider()
        provider.online_store.update(
            config=store.config,
            tables_to_delete=[],
            tables_to_keep=[notes_fv],
            entities_to_delete=[],
            entities_to_keep=[],
            partial=True,
        )
        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=[
                (
                    EntityKeyProto(
                        join_keys=["item_id"], entity_values=[ValueProto(int64_val=i)]
                    ),
                    {
                        "content": ValueProto(string_val=f"the {i}th sentence"),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
                for i in range(3)
            ],
            progress=None,
        )
        provider.online_write_batch(
            config=store.config,
            table=notes_fv,
            data=[
                (
                    EntityKeyProto(
                        join_keys=["item_id"], entity_values=[ValueProto(int64_val=i)]
                    ),
                    {"note": ValueProto(string_val=f"note {i}")},
                    _utc_now(),
                    _utc_now(),
                )
                for i in range(2)
            ],
            progress=None,
        )

        def search_documents() -> list[str]:
            result = store.retrieve_online_documents_v2(
                features=["document_embeddings:content", "document_embeddings:title"],
                query_string="sentence",
                top_k=3,
            ).to_dict()
            return sorted(result["title"])

        def search_notes() -> list[str]:
            rows = provider.retrieve_online_documents_v2(
                config=store.config,
                table=notes_fv,
                requested_features=["note"],
                embedding=None,
                top_k=2,
                query_string="note",
            )
            return sorted(features["note"].string_val for _, _, features in rows)

        # Run the notes search right after the document search has built its
        # index and before it queries it. If the notes search can rebuild the
        # index in that window, the document search reads the wrong one. If it has
        # to wait, the join times out and both searches finish in turn.
        build_search_table = sqlite_online_store._build_search_table
        other_search: dict[str, Any] = {}

        def run_other_search() -> None:
            try:
                other_search["notes"] = search_notes()
            except Exception as e:
                other_search["error"] = e

        def build_then_overlap(*args, **kwargs):
            build_search_table(*args, **kwargs)
            if "thread" not in other_search:
                other_search["thread"] = threading.Thread(target=run_other_search)
                other_search["thread"].start()
                other_search["thread"].join(timeout=2)

        monkeypatch.setattr(
            sqlite_online_store, "_build_search_table", build_then_overlap
        )

        assert search_documents() == ["Title 0", "Title 1", "Title 2"]
        other_search["thread"].join(timeout=30)
        assert "error" not in other_search
        assert other_search["notes"] == ["note 0", "note 1"]


def test_sqlite_search_overlapping_failed_write_batch() -> None:
    """A search during a write batch doesn't commit the rows written so far."""
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.text_search_enabled = True
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")
        provider = store._get_provider()

        def document(item_id: int, title: str, event_ts: Any) -> tuple:
            return (
                EntityKeyProto(
                    join_keys=["item_id"],
                    entity_values=[ValueProto(int64_val=item_id)],
                ),
                {
                    "content": ValueProto(string_val="a sentence"),
                    "title": ValueProto(string_val=title),
                },
                event_ts,
                _utc_now(),
            )

        def write(data: list, progress=None) -> None:
            provider.online_write_batch(
                config=store.config,
                table=document_embeddings_fv,
                data=data,
                progress=progress,
            )

        def search_titles() -> list[str]:
            result = store.retrieve_online_documents_v2(
                features=["document_embeddings:content", "document_embeddings:title"],
                query_string="sentence",
                top_k=10,
            ).to_dict()
            return sorted(result["title"])

        write([document(0, "original", _utc_now())])

        # Start a search once the first row of the batch is written. If it can run
        # inside the batch's transaction it finishes before the last row fails. If
        # it has to wait, the join times out and it runs after the rollback.
        search: dict[str, Any] = {}

        def run_search() -> None:
            try:
                search["titles"] = search_titles()
            except Exception as e:
                search["error"] = e

        def overlap_search(_: int) -> None:
            if "thread" not in search:
                search["thread"] = threading.Thread(target=run_search)
                search["thread"].start()
                search["thread"].join(timeout=2)

        with pytest.raises(AttributeError):
            write(
                [
                    document(0, "rewritten", _utc_now()),
                    document(1, "added", _utc_now()),
                    document(2, "invalid", None),  # fails without a timestamp
                ],
                progress=overlap_search,
            )
        search["thread"].join(timeout=30)

        assert "error" not in search
        assert search["titles"] == ["original"]
        assert search_titles() == ["original"]


@pytest.mark.skipif(
    sys.version_info[0:2] != (3, 10),
    reason="Only works on Python 3.10",
)
def test_sqlite_get_online_documents_is_repeatable() -> None:
    """Vector searches keep working after the first one."""
    vector_length = 8
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_1.py"), "file"
    ) as store:
        store.config.online_store.vector_enabled = True
        document_embeddings_fv = store.get_feature_view(name="document_embeddings")
        provider = store._get_provider()
        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=[
                (
                    EntityKeyProto(
                        join_keys=["item_id"], entity_values=[ValueProto(int64_val=i)]
                    ),
                    {
                        "Embeddings": ValueProto(
                            float_list_val=FloatListProto(
                                val=[float(i)] * vector_length
                            )
                        ),
                        "content": ValueProto(string_val=f"the {i}th sentence"),
                        "title": ValueProto(string_val=f"Title {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
                for i in range(5)
            ],
            progress=None,
        )
        query = [0.0] * vector_length

        for _ in range(2):
            result = store.retrieve_online_documents_v2(
                features=[
                    "document_embeddings:Embeddings",
                    "document_embeddings:title",
                ],
                query=query,
                top_k=3,
            ).to_dict()
            assert sorted(result["title"]) == ["Title 0", "Title 1", "Title 2"]

        for _ in range(2):
            result = store.retrieve_online_documents(
                features=[
                    "document_embeddings:Embeddings",
                    "document_embeddings:distance",
                ],
                query=query,
                top_k=3,
            ).to_dict()
            assert len(result["distance"]) == 3


@pytest.mark.skip(reason="Skipping this test as CI struggles with it")
def test_local_milvus() -> None:
    import random

    from pymilvus import MilvusClient

    random.seed(42)
    VECTOR_LENGTH: int = 768
    COLLECTION_NAME: str = "test_demo_collection"

    client = MilvusClient("./milvus_demo.db")

    for collection in client.list_collections():
        client.drop_collection(collection_name=collection)
    client.create_collection(
        collection_name=COLLECTION_NAME,
        dimension=VECTOR_LENGTH,
    )
    assert client.list_collections() == [COLLECTION_NAME]

    docs = [
        "Artificial intelligence was founded as an academic discipline in 1956.",
        "Alan Turing was the first person to conduct substantial research in AI.",
        "Born in Maida Vale, London, Turing was raised in southern England.",
    ]
    # Use fake representation with random vectors (vector_length dimension).
    vectors = [[random.uniform(-1, 1) for _ in range(VECTOR_LENGTH)] for _ in docs]
    data = [
        {"id": i, "vector": vectors[i], "text": docs[i], "subject": "history"}
        for i in range(len(vectors))
    ]

    print("Data has", len(data), "entities, each with fields: ", data[0].keys())
    print("Vector dim:", len(data[0]["vector"]))

    insert_res = client.insert(collection_name=COLLECTION_NAME, data=data)
    assert insert_res == {"insert_count": 3, "ids": [0, 1, 2], "cost": 0}

    query_vectors = [[random.uniform(-1, 1) for _ in range(VECTOR_LENGTH)]]

    search_res = client.search(
        collection_name=COLLECTION_NAME,  # target collection
        data=query_vectors,  # query vectors
        limit=2,  # number of returned entities
        output_fields=["text", "subject"],  # specifies fields to be returned
    )
    assert [j["id"] for j in search_res[0]] == [0, 1]
    query_result = client.query(
        collection_name=COLLECTION_NAME,
        filter="id == 0",
    )
    assert list(query_result[0].keys()) == ["id", "text", "subject", "vector"]

    client.drop_collection(collection_name=COLLECTION_NAME)


def test_milvus_lite_retrieve_online_documents_v2() -> None:
    """
    Test retrieving documents from the online store in local mode.
    """

    random.seed(42)
    n = 10  # number of samples - note: we'll actually double it
    vector_length = 10
    runner = CliRunner()
    with runner.local_repo(
        example_repo_py=get_example_repo("example_rag_feature_repo.py"),
        offline_store="file",
        online_store="milvus",
        apply=False,
        teardown=False,
    ) as store:
        from datetime import timedelta

        from feast import Entity, FeatureView, Field, FileSource
        from feast.types import Array, Float32, Int64, String, UnixTimestamp

        # This is for Milvus
        # Note that file source paths are not validated, so there doesn't actually need to be any data
        # at the paths for these file sources. Since these paths are effectively fake, this example
        # feature repo should not be used for historical retrieval.

        rag_documents_source = FileSource(
            path="data/embedded_documents.parquet",
            timestamp_field="event_timestamp",
            created_timestamp_column="created_timestamp",
        )

        item = Entity(
            name="item_id",  # The name is derived from this argument, not object name.
            join_keys=["item_id"],
            value_type=ValueType.INT64,
        )
        author = Entity(
            name="author_id",
            join_keys=["author_id"],
            value_type=ValueType.STRING,
        )

        document_embeddings = FeatureView(
            name="embedded_documents",
            entities=[item, author],
            schema=[
                Field(
                    name="vector",
                    dtype=Array(Float32),
                    vector_index=True,
                    vector_search_metric="COSINE",
                ),
                Field(name="item_id", dtype=Int64),
                Field(name="author_id", dtype=String),
                Field(name="created_timestamp", dtype=UnixTimestamp),
                Field(name="sentence_chunks", dtype=String),
                Field(name="event_timestamp", dtype=UnixTimestamp),
            ],
            source=rag_documents_source,
            ttl=timedelta(hours=24),
        )

        store.apply([rag_documents_source, item, document_embeddings])

        # Write some data to two tables
        document_embeddings_fv = store.get_feature_view(name="embedded_documents")

        provider = store._get_provider()

        item_keys = [
            EntityKeyProto(
                join_keys=["item_id", "author_id"],
                entity_values=[
                    ValueProto(int64_val=i),
                    ValueProto(string_val=f"author_{i}"),
                ],
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "vector": ValueProto(
                            float_list_val=FloatListProto(
                                val=np.random.random(
                                    vector_length,
                                )
                                + i
                            )
                        ),
                        "sentence_chunks": ValueProto(string_val=f"sentence chunk {i}"),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )
        documents_df = pd.DataFrame(
            {
                "item_id": [i for i in range(n)],
                "author_id": [f"author_{i}" for i in range(n)],
                "vector": [
                    np.random.random(
                        vector_length,
                    )
                    + i
                    for i in range(n)
                ],
                "sentence_chunks": [f"sentence chunk {i}" for i in range(n)],
                "event_timestamp": [_utc_now() for _ in range(n)],
                "created_timestamp": [_utc_now() for _ in range(n)],
            }
        )

        store.write_to_online_store(
            feature_view_name="embedded_documents",
            df=documents_df,
        )

        query_embedding = np.random.random(
            vector_length,
        )

        client = store._provider._online_store.client
        collection_name = client.list_collections()[0]
        search_params = {
            "metric_type": "COSINE",
            "params": {"nprobe": 10},
        }

        results = client.search(
            collection_name=collection_name,
            data=[query_embedding],
            anns_field="vector",
            search_params=search_params,
            limit=3,
            output_fields=[
                "item_id",
                "author_id",
                "sentence_chunks",
                "created_ts",
                "event_ts",
            ],
        )
        result = store.retrieve_online_documents_v2(
            features=[
                "embedded_documents:vector",
                "embedded_documents:item_id",
                "embedded_documents:author_id",
                "embedded_documents:sentence_chunks",
            ],
            query=query_embedding,
            top_k=3,
        ).to_dict()

        for k in ["vector", "item_id", "author_id", "sentence_chunks", "distance"]:
            assert k in result, f"Missing {k} in retrieve_online_documents response"
        assert len(result["distance"]) == len(results[0])

        # validate vector embeddings maintain their exact dimensions through online_write_batch
        stored_embeddings = result.get("vector", [])
        assert len(stored_embeddings) > 0, "Should have retrieved some embeddings"

        for i, embedding in enumerate(stored_embeddings):
            assert isinstance(embedding, list), (
                f"Embedding {i} should be a list, got {type(embedding)}"
            )
            assert len(embedding) == vector_length, (
                f"Embedding {i} dimension mismatch: got {len(embedding)}, expected {vector_length} dimensions"
            )
            assert all(isinstance(x, (int, float)) for x in embedding), (
                f"Embedding {i} contains non-numeric values: {[type(x) for x in embedding[:5]]}"
            )


def test_milvus_stored_writes_with_explode() -> None:
    """
    Test storing and retrieving exploded document embeddings with Milvus online store.
    """
    from feast import (
        Entity,
        RequestSource,
    )
    from feast.field import Field
    from feast.on_demand_feature_view import on_demand_feature_view
    from feast.types import (
        Array,
        Bytes,
        Float32,
        String,
        ValueType,
    )

    random.seed(42)
    runner = CliRunner()
    with runner.local_repo(
        example_repo_py=get_example_repo("example_rag_feature_repo.py"),
        offline_store="file",
        online_store="milvus",
        apply=False,
        teardown=False,
    ) as store:
        # Define entities and sources
        chunk = Entity(
            name="chunk", join_keys=["chunk_id"], value_type=ValueType.STRING
        )
        document = Entity(
            name="document", join_keys=["document_id"], value_type=ValueType.STRING
        )

        input_explode_request_source = RequestSource(
            name="document_source",
            schema=[
                Field(name="document_id", dtype=String),
                Field(name="document_text", dtype=String),
                Field(name="document_bytes", dtype=Bytes),
            ],
        )

        @on_demand_feature_view(
            entities=[chunk, document],
            sources=[input_explode_request_source],
            schema=[
                Field(name="document_id", dtype=String),
                Field(name="chunk_id", dtype=String),
                Field(name="chunk_text", dtype=String),
                Field(
                    name="vector",
                    dtype=Array(Float32),
                    vector_index=True,
                    vector_search_metric="COSINE",  # Use COSINE like in Milvus test
                ),
            ],
            mode="python",
            write_to_online_store=True,
        )
        def milvus_explode_feature_view(inputs: dict[str, Any]):
            output: dict[str, Any] = {
                "document_id": ["doc_1", "doc_1", "doc_2", "doc_2"],
                "chunk_id": ["chunk-1", "chunk-2", "chunk-1", "chunk-2"],
                "chunk_text": [
                    "hello friends",
                    "how are you?",
                    "This is a test.",
                    "Document chunking example.",
                ],
                "vector": [
                    [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                    [0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                    [0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                    [0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                ],
            }
            return output

        # Apply the feature store configuration
        store.apply(
            [
                chunk,
                document,
                input_explode_request_source,
                milvus_explode_feature_view,
            ]
        )

        # Verify feature view registration
        odfv_applied = store.get_on_demand_feature_view("milvus_explode_feature_view")
        assert odfv_applied.features[1].vector_index
        assert odfv_applied.entities == [chunk.name, document.name]
        assert odfv_applied.entity_columns[0].name == document.join_key
        assert odfv_applied.entity_columns[1].name == chunk.join_key

        # Write to online store
        odfv_entity_rows_to_write = [
            {
                "document_id": "document_1",
                "document_text": "Hello world. How are you?",
            },
            {
                "document_id": "document_2",
                "document_text": "This is a test. Document chunking example.",
            },
        ]
        store.write_to_online_store(
            feature_view_name="milvus_explode_feature_view",
            df=odfv_entity_rows_to_write,
        )

        # Verify feature retrieval
        fv_entity_rows_to_read = [
            {
                "document_id": "doc_1",
                "chunk_id": "chunk-2",
            },
            {
                "document_id": "doc_2",
                "chunk_id": "chunk-1",
            },
        ]

        online_response = store.get_online_features(
            entity_rows=fv_entity_rows_to_read,
            features=[
                "milvus_explode_feature_view:document_id",
                "milvus_explode_feature_view:chunk_id",
                "milvus_explode_feature_view:chunk_text",
            ],
        ).to_dict()

        assert sorted(list(online_response.keys())) == sorted(
            [
                "chunk_id",
                "chunk_text",
                "document_id",
            ]
        )

        # Test vector search using Milvus
        # Query vector closest to doc_2/chunk-1 [0,0,1,0,...] then doc_1/chunk-2 [0,1,0,0,...]
        query_embedding = [0.0, 0.3, 0.9, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]

        # First get Milvus client and search directly
        client = store._provider._online_store.client
        collection_name = client.list_collections()[0]
        search_params = {
            "metric_type": "COSINE",
            "params": {"nprobe": 10},
        }

        direct_results = client.search(
            collection_name=collection_name,
            data=[query_embedding],
            anns_field="vector",
            search_params=search_params,
            limit=2,
            output_fields=["document_id", "chunk_id", "chunk_text"],
        )

        # Then use the Feast API
        feast_results = store.retrieve_online_documents_v2(
            features=[
                "milvus_explode_feature_view:document_id",
                "milvus_explode_feature_view:chunk_id",
                "milvus_explode_feature_view:chunk_text",
            ],
            query=query_embedding,
            top_k=2,
        ).to_dict()

        # Validate vector search results
        assert "document_id" in feast_results
        assert "chunk_id" in feast_results
        assert "chunk_text" in feast_results
        assert "distance" in feast_results
        assert len(feast_results["distance"]) == 2
        assert len(feast_results["document_id"]) == 2
        assert (
            len(direct_results[0]) == 2
        )  # Verify both approaches return same number of results
        del feast_results["distance"]

        assert feast_results == {
            "document_id": ["doc_2", "doc_1"],
            "chunk_id": ["chunk-1", "chunk-2"],
            "chunk_text": ["This is a test.", "how are you?"],
        }


def test_milvus_native_from_feast_data() -> None:
    import random
    from datetime import datetime

    import numpy as np
    from pymilvus import MilvusClient

    random.seed(42)
    VECTOR_LENGTH = 10  # Matches vector_length from the Feast example
    COLLECTION_NAME = "embedded_documents"

    # Initialize Milvus client with local setup
    client = MilvusClient("./milvus_demo.db")

    # Clear and recreate collection
    for collection in client.list_collections():
        client.drop_collection(collection_name=collection)
    client.create_collection(
        collection_name=COLLECTION_NAME,
        dimension=VECTOR_LENGTH,
        metric_type="COSINE",  # Matches Feast's vector_search_metric
    )
    assert client.list_collections() == [COLLECTION_NAME]

    # Prepare data for insertion, similar to the Feast example
    n = 10  # Number of items
    data = []
    for i in range(n):
        vector = (np.random.random(VECTOR_LENGTH) + i).tolist()
        data.append(
            {
                "id": i,
                "vector": vector,
                "item_id": i,
                "author_id": f"author_{i}",
                "sentence_chunks": f"sentence chunk {i}",
                "event_timestamp": datetime.utcnow().isoformat(),
                "created_timestamp": datetime.utcnow().isoformat(),
            }
        )

    print("Data has", len(data), "entities, each with fields:", data[0].keys())

    # Insert data into Milvus
    insert_res = client.insert(collection_name=COLLECTION_NAME, data=data)
    assert insert_res == {"insert_count": n, "ids": list(range(n)), "cost": 0}

    # Perform a vector search using a random query embedding
    query_embedding = (np.random.random(VECTOR_LENGTH)).tolist()
    search_res = client.search(
        collection_name=COLLECTION_NAME,
        data=[query_embedding],
        limit=5,  # Top 3 results
        output_fields=["item_id", "author_id", "sentence_chunks"],
    )

    # Validate the search results
    assert len(search_res[0]) == 5
    print("Search Results:", search_res[0])

    # Clean up the collection
    client.drop_collection(collection_name=COLLECTION_NAME)


def test_milvus_keyword_search() -> None:
    """
    Test retrieving documents from the Milvus online store using keyword search.
    """
    random.seed(42)
    n = 10  # number of samples
    vector_length = 10
    runner = CliRunner()
    with runner.local_repo(
        example_repo_py=get_example_repo("example_rag_feature_repo.py"),
        offline_store="file",
        online_store="milvus",
        apply=False,
        teardown=False,
    ) as store:
        from datetime import timedelta

        from feast import Entity, FeatureView, Field, FileSource
        from feast.types import Array, Float32, Int64, String, UnixTimestamp

        rag_documents_source = FileSource(
            path="data/embedded_documents.parquet",
            timestamp_field="event_timestamp",
            created_timestamp_column="created_timestamp",
        )

        item = Entity(
            name="item_id",
            join_keys=["item_id"],
            value_type=ValueType.INT64,
        )
        author = Entity(
            name="author_id",
            join_keys=["author_id"],
            value_type=ValueType.STRING,
        )

        document_embeddings = FeatureView(
            name="text_documents",
            entities=[item, author],
            schema=[
                Field(
                    name="vector",
                    dtype=Array(Float32),
                    vector_index=True,
                    vector_search_metric="COSINE",
                ),
                Field(name="item_id", dtype=Int64),
                Field(name="author_id", dtype=String),
                Field(name="content", dtype=String),
                Field(name="title", dtype=String),
                Field(name="created_timestamp", dtype=UnixTimestamp),
                Field(name="event_timestamp", dtype=UnixTimestamp),
            ],
            source=rag_documents_source,
            ttl=timedelta(hours=24),
        )

        store.apply([rag_documents_source, item, document_embeddings])

        # Write some data with specific text content for keyword search
        document_embeddings_fv = store.get_feature_view(name="text_documents")
        provider = store._get_provider()

        contents = [
            "Feast is an open source feature store for machine learning",
            "Feature stores solve the problem of coordinating features for training and serving",
            "Milvus is a vector database that can be used with Feast",
            "Keyword search uses BM25 algorithm for relevance ranking",
            "Vector search uses embeddings for semantic similarity",
            "Python is a popular programming language for machine learning",
            "Feast supports multiple storage backends for online and offline use cases",
            "Online stores are used for low-latency feature serving",
            "Offline stores are used for batch feature retrieval during training",
            "Feast enables data scientists to define, manage, and share features",
        ]

        titles = [
            "Introduction to Feast",
            "Feature Store Benefits",
            "Using Milvus with Feast",
            "Keyword Search Fundamentals",
            "Vector Search Overview",
            "Python for ML",
            "Feast Storage Options",
            "Online Serving with Feast",
            "Offline Training Support",
            "Feast for Data Scientists",
        ]

        item_keys = [
            EntityKeyProto(
                join_keys=["item_id", "author_id"],
                entity_values=[
                    ValueProto(int64_val=i),
                    ValueProto(string_val=f"author_{i}"),
                ],
            )
            for i in range(n)
        ]
        data = []
        for i, item_key in enumerate(item_keys):
            data.append(
                (
                    item_key,
                    {
                        "vector": ValueProto(
                            float_list_val=FloatListProto(
                                val=np.random.random(vector_length)
                            )
                        ),
                        "content": ValueProto(string_val=contents[i]),
                        "title": ValueProto(string_val=titles[i]),
                    },
                    _utc_now(),
                    _utc_now(),
                )
            )

        provider.online_write_batch(
            config=store.config,
            table=document_embeddings_fv,
            data=data,
            progress=None,
        )

        # Test keyword search for "Milvus"
        result_milvus = store.retrieve_online_documents_v2(
            features=[
                "text_documents:content",
                "text_documents:title",
            ],
            query_string="Milvus",
            top_k=3,
        ).to_dict()

        # Verify that documents containing "Milvus" are returned
        assert len(result_milvus["content"]) > 0
        assert any("Milvus" in content for content in result_milvus["content"])

        # Test keyword search for "machine learning"
        result_ml = store.retrieve_online_documents_v2(
            features=[
                "text_documents:content",
                "text_documents:title",
            ],
            query_string="machine learning",
            top_k=3,
        ).to_dict()

        # Verify that documents containing "machine learning" are returned
        assert len(result_ml["content"]) > 0
        assert any(
            "machine learning" in content.lower() for content in result_ml["content"]
        )

        # Test hybrid search (vector + keyword)
        query_embedding = np.random.random(vector_length).tolist()
        result_hybrid = store.retrieve_online_documents_v2(
            features=[
                "text_documents:content",
                "text_documents:title",
                "text_documents:vector",
            ],
            query=query_embedding,
            query_string="Feast",
            top_k=3,
        ).to_dict()

        # Verify hybrid search results
        assert len(result_hybrid["content"]) > 0
        assert any("Feast" in content for content in result_hybrid["content"])
        assert len(result_hybrid["vector"]) > 0


def test_milvus_update_preserves_collection_cache() -> None:
    """
    Regression test: update() used to overwrite self._collections with the
    describe_collection() dict of the last processed table, replacing the
    dict-of-dicts cache with a single flat dict.  After the fix, each call
    to _get_or_create_collection() updates the keyed entry in-place and the
    cache remains a proper mapping from collection name to collection info.
    """
    from datetime import timedelta

    from feast import Entity, FeatureView, Field, FileSource
    from feast.types import Array, Float32, Int64, String

    runner = CliRunner()
    with runner.local_repo(
        example_repo_py=get_example_repo("example_rag_feature_repo.py"),
        offline_store="file",
        online_store="milvus",
        apply=False,
        teardown=False,
    ) as store:
        source = FileSource(
            path="data/dummy.parquet",
            timestamp_field="event_timestamp",
            created_timestamp_column="created_timestamp",
        )
        entity_a = Entity(name="id_a", join_keys=["id_a"], value_type=ValueType.INT64)
        entity_b = Entity(name="id_b", join_keys=["id_b"], value_type=ValueType.INT64)

        fv_a = FeatureView(
            name="fv_a",
            entities=[entity_a],
            schema=[
                Field(name="id_a", dtype=Int64),
                Field(
                    name="vec_a",
                    dtype=Array(Float32),
                    vector_index=True,
                    vector_search_metric="COSINE",
                ),
                Field(name="text_a", dtype=String),
            ],
            source=source,
            ttl=timedelta(hours=1),
        )
        fv_b = FeatureView(
            name="fv_b",
            entities=[entity_b],
            schema=[
                Field(name="id_b", dtype=Int64),
                Field(
                    name="vec_b",
                    dtype=Array(Float32),
                    vector_index=True,
                    vector_search_metric="COSINE",
                ),
                Field(name="text_b", dtype=String),
            ],
            source=source,
            ttl=timedelta(hours=1),
        )

        store.apply([source, entity_a, entity_b, fv_a, fv_b])

        online_store = store._provider._online_store
        # After applying two feature views, the cache must be a proper dict
        # mapping collection names to collection-info dicts, not a flat dict.
        assert isinstance(online_store._collections, dict), (
            "_collections should be a dict"
        )
        collection_name_a = f"{store.config.project}_fv_a"
        collection_name_b = f"{store.config.project}_fv_b"
        assert collection_name_a in online_store._collections, (
            f"Cache missing entry for {collection_name_a}"
        )
        assert collection_name_b in online_store._collections, (
            f"Cache missing entry for {collection_name_b} — "
            "update() likely overwrote _collections with a single collection dict"
        )
        # Each cached value must be a collection-info dict (has a 'fields' key),
        # not itself keyed by collection name.
        for name in [collection_name_a, collection_name_b]:
            assert "fields" in online_store._collections[name], (
                f"Cache entry for {name} looks like a corrupted flat dict"
            )


def test_milvus_plan_returns_empty_list() -> None:
    """
    Regression test: plan() used to raise NotImplementedError, causing
    `feast plan` to crash for any project using the Milvus online store.
    It should return [] matching the OnlineStore base class default.
    """
    from feast.infra.online_stores.milvus_online_store.milvus import MilvusOnlineStore

    store = MilvusOnlineStore()
    result = store.plan(config=None, desired_registry_proto=None)  # type: ignore[arg-type]
    assert result == [], f"plan() should return [] but returned {result!r}"


def test_milvus_retrieve_online_documents_v2_missing_entity_key() -> None:
    """
    Regression test: retrieve_online_documents_v2() passed the raw
    hit.get("entity", {}).get(composite_key_name, None) directly to
    bytes.fromhex(), raising TypeError when the key was absent.
    After the fix, a missing composite key produces a None entity_key_proto
    instead of crashing.
    """
    from datetime import timedelta
    from unittest.mock import patch

    from feast import Entity, FeatureView, Field, FileSource
    from feast.types import Array, Float32, Int64, String

    runner = CliRunner()
    with runner.local_repo(
        example_repo_py=get_example_repo("example_rag_feature_repo.py"),
        offline_store="file",
        online_store="milvus",
        apply=False,
        teardown=False,
    ) as store:
        source = FileSource(
            path="data/dummy.parquet",
            timestamp_field="event_timestamp",
            created_timestamp_column="created_timestamp",
        )
        entity = Entity(name="doc_id", join_keys=["doc_id"], value_type=ValueType.INT64)
        fv = FeatureView(
            name="docs",
            entities=[entity],
            schema=[
                Field(name="doc_id", dtype=Int64),
                Field(
                    name="vec",
                    dtype=Array(Float32),
                    vector_index=True,
                    vector_search_metric="COSINE",
                ),
                Field(name="text", dtype=String),
            ],
            source=source,
            ttl=timedelta(hours=1),
        )
        store.apply([source, entity, fv])

        online_store = store._provider._online_store
        fv_obj = store.get_feature_view("docs")
        # Simulate a search hit that is missing the composite primary key.
        fake_hit = {
            "entity": {
                "event_ts": int(_utc_now().timestamp() * 1e6),
                "created_ts": int(_utc_now().timestamp() * 1e6),
                "text": "hello",
            },
            "distance": 0.9,
        }

        mock_results = [[fake_hit]]
        with patch.object(online_store.client, "search", return_value=mock_results):
            with patch.object(
                online_store.client, "load_collection", return_value=None
            ):
                # Before the fix this raised TypeError: fromhex argument must be str, not None
                result = online_store.retrieve_online_documents_v2(
                    config=store.config,
                    table=fv_obj,
                    requested_features=["text"],
                    embedding=[0.1] * 10,
                    top_k=1,
                )
        assert len(result) == 1
        _ts, entity_key_proto, _features = result[0]
        assert entity_key_proto is None, (
            "entity_key_proto should be None when the composite key is absent from the hit"
        )
