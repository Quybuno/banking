-- Câu hỏi 8 (ADR-0017 Phương án A): Chỉ số chất lượng và control totals theo run
-- Kết nối Metabase: database `n06_control`, role `n06_control_ro` (chỉ SELECT `quality_metrics`).
-- Bao gồm cả các run bị QUALITY_GATE_BLOCKED (status = 'FAIL') chưa publish sang mart.

SELECT
    dataset_id,
    business_date,
    run_id,
    layer,
    entity,
    metric_name,
    metric_value,
    status,
    details,
    created_at
FROM public.quality_metrics
ORDER BY created_at DESC, dataset_id, business_date, layer, entity, metric_name
LIMIT 500;
