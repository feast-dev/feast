import {
  assetTypeBadgeLabel,
  getCatalogFields,
  projectScopedFilePlaceholder,
  projectScopedPathHelp,
} from "./catalogFields";

describe("catalogFields", () => {
  it("reads camelCase and snake_case catalog fields", () => {
    expect(
      getCatalogFields({
        spec: {
          assetType: "table",
          format: "iceberg",
          uuid: "11111111-1111-1111-1111-111111111111",
          displayName: "Customers",
          metadataLocation: "s3://bucket/meta",
          labels: ["gold", "pii"],
        },
      }),
    ).toEqual({
      assetType: "table",
      format: "iceberg",
      uuid: "11111111-1111-1111-1111-111111111111",
      displayName: "Customers",
      metadataLocation: "s3://bucket/meta",
      labels: ["gold", "pii"],
    });

    expect(
      getCatalogFields({
        spec: {
          asset_type: "feature_retrieval",
          format: "parquet",
          display_name: "Training",
          metadata_location: "file:///tmp/x.parquet",
          labels: ["legacy"],
        },
      }),
    ).toMatchObject({
      assetType: "feature_retrieval",
      format: "parquet",
      displayName: "Training",
      metadataLocation: "file:///tmp/x.parquet",
      labels: ["legacy"],
    });
  });

  it("formats asset type labels and project path helpers", () => {
    expect(assetTypeBadgeLabel("feature_retrieval")).toBe("feature retrieval");
    expect(assetTypeBadgeLabel("table")).toBe("table");
    expect(projectScopedFilePlaceholder("demo")).toContain("/demo/");
    expect(projectScopedPathHelp("demo")).toContain("demo/");
  });
});
