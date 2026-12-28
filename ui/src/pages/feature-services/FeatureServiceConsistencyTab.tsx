import React, { useMemo, useState } from "react";
import { useParams } from "react-router-dom";
import {
  EuiPanel,
  EuiTitle,
  EuiText,
  EuiSpacer,
  EuiHorizontalRule,
  EuiFlexGroup,
  EuiFlexItem,
  EuiFormRow,
  EuiFieldNumber,
  EuiButton,
  EuiButtonIcon,
  EuiStat,
  EuiBasicTable,
  EuiBasicTableColumn,
  EuiBadge,
  EuiCallOut,
} from "@elastic/eui";
import {
  useConsistencyCheck,
  type ConsistencyFeatureResult,
  type ConsistencySample,
} from "../../queries/useMonitoringApi";

interface FeatureRow extends ConsistencyFeatureResult {
  feature: string;
}

const scoreColor = (score: number | null | undefined): string => {
  if (score === null || score === undefined) return "subdued";
  if (score >= 0.99) return "success";
  if (score >= 0.95) return "warning";
  return "danger";
};

// Human labels + colors for divergence causes returned by the backend.
const REASON_META: Record<string, { label: string; color: string }> = {
  value_mismatch: { label: "Value mismatch", color: "danger" },
  ttl_expired: { label: "TTL expired (stale)", color: "warning" },
  missing_key: { label: "Missing key", color: "warning" },
  null_value: { label: "Null value", color: "warning" },
  serving_error: { label: "Serving error", color: "danger" },
  online_null: { label: "Online null", color: "warning" },
  offline_null: { label: "Offline null", color: "warning" },
};

const reasonMeta = (reason: string) =>
  REASON_META[reason] || { label: reason, color: "hollow" };

const fmtVal = (v: unknown): string => {
  if (v === null || v === undefined) return "—";
  if (typeof v === "number")
    return Number.isInteger(v) ? String(v) : v.toFixed(4);
  return String(v);
};

const fmtDelta = (v: number | null | undefined): string =>
  v === null || v === undefined ? "—" : `${v >= 0 ? "+" : ""}${v.toFixed(4)}`;

// Keys on a sample that are not entity/request-source columns.
const SAMPLE_META_KEYS = new Set([
  "online",
  "offline",
  "delta",
  "status",
  "reason",
  "__request_id",
  "__log_timestamp",
]);

const entityKeyPairs = (s: ConsistencySample): string =>
  Object.entries(s)
    .filter(([k]) => !SAMPLE_META_KEYS.has(k))
    .map(([k, v]) => `${k}=${fmtVal(v)}`)
    .join(", ");

const DivergenceDetail = ({ row }: { row: FeatureRow }) => {
  const causes = row.cause_breakdown || {};
  const samples = row.samples || [];

  const sampleColumns: EuiBasicTableColumn<ConsistencySample>[] = [
    {
      name: "Request",
      render: (s: ConsistencySample) => (
        <code>{String(s.__request_id ?? "")}</code>
      ),
    },
    {
      name: "Entity keys",
      render: (s: ConsistencySample) => entityKeyPairs(s),
    },
    { name: "Online", render: (s: ConsistencySample) => fmtVal(s.online) },
    { name: "Offline", render: (s: ConsistencySample) => fmtVal(s.offline) },
    { name: "Δ", render: (s: ConsistencySample) => fmtDelta(s.delta) },
    {
      name: "Reason",
      render: (s: ConsistencySample) => {
        const m = reasonMeta(s.reason);
        return <EuiBadge color={m.color}>{m.label}</EuiBadge>;
      },
    },
    {
      name: "Logged at",
      render: (s: ConsistencySample) => (
        <EuiText size="xs" color="subdued">
          {String(s.__log_timestamp ?? "")}
        </EuiText>
      ),
    },
  ];

  return (
    <div style={{ width: "100%" }}>
      <EuiSpacer size="s" />
      {Object.keys(causes).length > 0 && (
        <>
          <EuiText size="xs" color="subdued">
            <strong>Causes</strong>
          </EuiText>
          <EuiSpacer size="xs" />
          <EuiFlexGroup gutterSize="s" wrap responsive={false}>
            {Object.entries(causes).map(([reason, count]) => {
              const m = reasonMeta(reason);
              return (
                <EuiFlexItem grow={false} key={reason}>
                  <EuiBadge color={m.color}>
                    {m.label}: {count}
                  </EuiBadge>
                </EuiFlexItem>
              );
            })}
          </EuiFlexGroup>
          <EuiSpacer size="s" />
        </>
      )}
      {samples.length > 0 ? (
        <EuiBasicTable
          items={samples}
          columns={sampleColumns}
          tableLayout="auto"
        />
      ) : (
        <EuiText size="s" color="subdued">
          No divergent rows to show.
        </EuiText>
      )}
      <EuiSpacer size="m" />
    </div>
  );
};

// Consistency measurement scoped to a single feature service. The service is
// fixed by the page it lives on, so there is no selector here.
const FeatureServiceConsistencyTab = () => {
  const { featureServiceName, projectName } = useParams();
  const [sampleRate, setSampleRate] = useState(1.0);
  const [expandedMap, setExpandedMap] = useState<
    Record<string, React.ReactNode>
  >({});
  const mutation = useConsistencyCheck();
  const result = mutation.data;

  const featureRows: FeatureRow[] = useMemo(() => {
    if (!result?.features) return [];
    return Object.entries(result.features).map(([feature, stats]) => ({
      feature,
      ...stats,
    }));
  }, [result]);

  const toggleRow = (row: FeatureRow) => {
    setExpandedMap((prev) => {
      const next = { ...prev };
      if (next[row.feature]) {
        delete next[row.feature];
      } else {
        next[row.feature] = <DivergenceDetail row={row} />;
      }
      return next;
    });
  };

  const handleRun = () => {
    if (!featureServiceName) return;
    setExpandedMap({});
    mutation.mutate({
      project: projectName || "",
      feature_service_name: featureServiceName,
      sample_rate: sampleRate,
    });
  };

  const hasDetail = (row: FeatureRow): boolean =>
    (row.samples?.length ?? 0) > 0 ||
    Object.keys(row.cause_breakdown || {}).length > 0;

  const columns: EuiBasicTableColumn<FeatureRow>[] = [
    {
      field: "feature",
      name: "Feature",
      render: (full: string) => {
        const idx = full.indexOf("__");
        const view = idx >= 0 ? full.slice(0, idx) : "";
        const feat = idx >= 0 ? full.slice(idx + 2) : full;
        return (
          <div>
            <EuiText size="s">
              <strong>{feat}</strong>
            </EuiText>
            {view && (
              <EuiText size="xs" color="subdued">
                {view}
              </EuiText>
            )}
          </div>
        );
      },
    },
    {
      field: "match_rate",
      name: "Match rate",
      render: (rate: number | null) =>
        rate === null ? (
          <EuiBadge color="hollow">n/a</EuiBadge>
        ) : (
          <EuiBadge color={scoreColor(rate)}>
            {(rate * 100).toFixed(2)}%
          </EuiBadge>
        ),
    },
    { field: "comparable", name: "Compared" },
    {
      field: "mismatches",
      name: "Mismatches",
      render: (n: number) =>
        n > 0 ? <EuiBadge color="danger">{n}</EuiBadge> : <span>{n}</span>,
    },
    {
      field: "null_divergence",
      name: "Null divergence",
      render: (n: number) =>
        n > 0 ? <EuiBadge color="warning">{n}</EuiBadge> : <span>{n}</span>,
    },
    {
      align: "right",
      width: "40px",
      isExpander: true,
      name: "",
      render: (row: FeatureRow) =>
        hasDetail(row) ? (
          <EuiButtonIcon
            onClick={(e: React.MouseEvent) => {
              e.stopPropagation();
              toggleRow(row);
            }}
            aria-label={expandedMap[row.feature] ? "Collapse" : "Expand"}
            iconType={expandedMap[row.feature] ? "arrowDown" : "arrowRight"}
          />
        ) : null,
    },
  ];

  return (
    <EuiPanel hasBorder>
      <EuiTitle size="xs">
        <h3>Online/Offline Consistency</h3>
      </EuiTitle>
      <EuiHorizontalRule margin="xs" />
      <EuiText size="s" color="subdued">
        <p>
          Replays this feature service&apos;s serving logs through the offline
          store (point-in-time correct) and compares the recomputed values
          against what was served online — measuring training/serving skew.
          Expand a feature to see which requests diverged and why.
        </p>
      </EuiText>
      <EuiSpacer size="m" />

      <EuiFlexGroup alignItems="flexStart" gutterSize="m" responsive={false}>
        <EuiFlexItem grow={false} style={{ minWidth: 160 }}>
          <EuiFormRow label="Sample rate" helpText="Fraction of logs to replay">
            <EuiFieldNumber
              value={sampleRate}
              min={0}
              max={1}
              step={0.1}
              onChange={(e) => setSampleRate(Number(e.target.value))}
            />
          </EuiFormRow>
        </EuiFlexItem>
        <EuiFlexItem grow={false}>
          <EuiFormRow hasEmptyLabelSpace>
            <EuiButton
              onClick={handleRun}
              isLoading={mutation.isLoading}
              isDisabled={!featureServiceName}
              fill
            >
              Measure consistency
            </EuiButton>
          </EuiFormRow>
        </EuiFlexItem>
      </EuiFlexGroup>

      <EuiSpacer size="l" />

      {mutation.isError && (
        <EuiCallOut
          title="Failed to measure consistency"
          color="danger"
          iconType="alert"
        >
          <p>{(mutation.error as Error)?.message}</p>
        </EuiCallOut>
      )}

      {result?.status === "skipped" && (
        <EuiCallOut
          title="Nothing to compare"
          color="warning"
          iconType="iInCircle"
        >
          <p>{result.reason}</p>
        </EuiCallOut>
      )}

      {result?.status === "success" && (
        <>
          <EuiFlexGroup>
            <EuiFlexItem>
              <EuiStat
                title={
                  result.overall_consistency_score === null ||
                  result.overall_consistency_score === undefined
                    ? "n/a"
                    : `${(result.overall_consistency_score * 100).toFixed(2)}%`
                }
                description="Overall consistency score"
                titleColor={scoreColor(result.overall_consistency_score)}
              />
            </EuiFlexItem>
            <EuiFlexItem>
              <EuiStat
                title={`${result.rows_compared ?? 0}`}
                description="Rows compared"
              />
            </EuiFlexItem>
            <EuiFlexItem>
              <EuiStat
                title={`${result.total_null_divergence ?? 0}`}
                description="Null divergences"
                titleColor={
                  (result.total_null_divergence ?? 0) > 0
                    ? "warning"
                    : "success"
                }
              />
            </EuiFlexItem>
          </EuiFlexGroup>
          <EuiSpacer size="m" />
          <EuiBasicTable
            items={featureRows}
            columns={columns}
            itemId="feature"
            itemIdToExpandedRowMap={expandedMap}
            rowProps={(row: FeatureRow) =>
              hasDetail(row)
                ? {
                    onClick: () => toggleRow(row),
                    style: { cursor: "pointer" },
                  }
                : {}
            }
          />
          <EuiSpacer size="s" />
          <EuiText size="xs" color="subdued">
            Expand a row with mismatches or null divergences to see the
            diverging requests, online vs offline values, and the cause.
          </EuiText>
          {result.uncompared_features &&
            result.uncompared_features.length > 0 && (
              <>
                <EuiSpacer size="m" />
                <EuiCallOut
                  title={`${result.uncompared_features.length} feature${
                    result.uncompared_features.length === 1 ? "" : "s"
                  } could not be measured`}
                  color="warning"
                  iconType="alert"
                >
                  <p>
                    {result.uncompared_reason ||
                      "These features were served online but were not reproduced by the offline replay, so no consistency could be computed for them."}
                  </p>
                  <EuiFlexGroup gutterSize="s" wrap responsive={false}>
                    {result.uncompared_features.map((name) => (
                      <EuiFlexItem grow={false} key={name}>
                        <EuiBadge color="hollow">{name}</EuiBadge>
                      </EuiFlexItem>
                    ))}
                  </EuiFlexGroup>
                </EuiCallOut>
              </>
            )}
        </>
      )}
    </EuiPanel>
  );
};

export default FeatureServiceConsistencyTab;
