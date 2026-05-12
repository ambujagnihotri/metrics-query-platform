package com.weatherinsights.dashboard.dto;

import com.weatherinsights.dashboard.enums.MetricType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class CreateMetricRequest {

  @NotBlank(message = "Sensor ID is required")
  private String sensorId;

  @NotNull(message = "Metric type is required")
  private MetricType metricType;

  @NotNull(message = "Metric value is required")
  private Double metricValue;

}
