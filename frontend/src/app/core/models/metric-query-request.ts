export interface MetricQueryRequest {
  sensorIds: string[];
  metricTypes: string[];
  statisticType: string;
  startDate: string | null;
  endDate: string | null;
}
