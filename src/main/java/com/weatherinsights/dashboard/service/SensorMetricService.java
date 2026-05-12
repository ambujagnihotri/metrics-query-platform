package com.weatherinsights.dashboard.service;

import com.weatherinsights.dashboard.dto.CreateMetricRequest;
import com.weatherinsights.dashboard.dto.MetricQueryRequest;
import com.weatherinsights.dashboard.dto.MetricQueryResponse;
import java.util.List;

public interface SensorMetricService {

  void createMetric(CreateMetricRequest request);

  List<MetricQueryResponse> queryMetrics(MetricQueryRequest request);
}
