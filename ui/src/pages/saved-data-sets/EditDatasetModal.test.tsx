import { buildDatasetPayload, DatasetPayloadFields } from "./EditDatasetModal";

const baseFields: DatasetPayloadFields = {
  datasetName: "driver_training",
  features: ["driver_hourly_stats:conv_rate"],
  joinKeys: ["driver_id"],
  storagePath: "s3://bucket/datasets/driver_training.parquet",
  storageType: "file",
  tags: {},
  fullFeatureNames: false,
  labels: [],
};

describe("buildDatasetPayload", () => {
  test("carries an explicit metadata_location through an edit", () => {
    // Regression: editing a dataset whose catalog metadata pointer differs from
    // its storage path must preserve the pointer. The REST handler re-infers an
    // omitted metadata_location from storage_path, so dropping it would
    // silently replace the real pointer with the storage directory/table path.
    const payload = buildDatasetPayload({
      ...baseFields,
      labels: ["pii"],
      metadataLocation: "s3://bucket/catalog/driver_training/metadata.json",
    });

    expect(payload.metadata_location).toBe(
      "s3://bucket/catalog/driver_training/metadata.json",
    );
    // It must not have collapsed to the storage path.
    expect(payload.metadata_location).not.toBe(payload.storage_path);
    expect(payload.allow_override).toBe(true);
    expect(payload.labels).toEqual(["pii"]);
  });

  test("omits metadata_location when the dataset has no explicit pointer", () => {
    // With no stored pointer the handler is free to infer one from storage.
    const payload = buildDatasetPayload({ ...baseFields });

    expect(payload.metadata_location).toBeUndefined();
  });

  test("omits storage_file_format for non-spark storage", () => {
    const payload = buildDatasetPayload({
      ...baseFields,
      storageFileFormat: "parquet",
    });

    expect(payload.storage_file_format).toBeUndefined();
  });

  test("keeps storage_file_format for spark storage", () => {
    const payload = buildDatasetPayload({
      ...baseFields,
      storageType: "spark",
      storageFileFormat: "parquet",
    });

    expect(payload.storage_file_format).toBe("parquet");
  });
});
