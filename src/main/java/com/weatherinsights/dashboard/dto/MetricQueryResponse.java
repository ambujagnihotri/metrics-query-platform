package com.weatherinsights.dashboard.dto;

import com.weatherinsights.dashboard.enums.MetricType;
import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public class MetricQueryResponse {

  private MetricType metricType;
  private Double value;
  private Boolean hasData;
}
