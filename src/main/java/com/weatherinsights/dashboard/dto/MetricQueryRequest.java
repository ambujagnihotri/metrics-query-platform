package com.weatherinsights.dashboard.dto;

import com.weatherinsights.dashboard.enums.MetricType;
import com.weatherinsights.dashboard.enums.StatisticType;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.time.LocalDateTime;
import java.util.List;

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
public class MetricQueryRequest {

  private List<String> sensorIds;

  @NotEmpty(message = "At least one metric type is required")
  private List<MetricType> metricTypes;

  @NotNull(message = "Statistic type is required")
  private StatisticType statisticType;

  private LocalDateTime startDate;

  private LocalDateTime endDate;
}
