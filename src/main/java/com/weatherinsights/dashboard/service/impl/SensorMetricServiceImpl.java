package com.weatherinsights.dashboard.service.impl;

import com.weatherinsights.dashboard.dto.CreateMetricRequest;
import com.weatherinsights.dashboard.dto.MetricQueryRequest;
import com.weatherinsights.dashboard.dto.MetricQueryResponse;
import com.weatherinsights.dashboard.entity.SensorMetric;
import com.weatherinsights.dashboard.enums.StatisticType;
import com.weatherinsights.dashboard.repository.SensorMetricRepository;
import com.weatherinsights.dashboard.service.SensorMetricService;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class SensorMetricServiceImpl implements SensorMetricService {

  private final SensorMetricRepository sensorMetricRepository;

  @Override
  public void createMetric(CreateMetricRequest request) {

    SensorMetric sensorMetric = new SensorMetric();

    sensorMetric.setSensorId(request.getSensorId());
    sensorMetric.setMetricType(request.getMetricType());
    sensorMetric.setMetricValue(request.getMetricValue());
    sensorMetric.setRecordedAt(LocalDateTime.now());

    sensorMetricRepository.save(sensorMetric);
  }

  @Override
  public List<MetricQueryResponse> queryMetrics(MetricQueryRequest request) {

    // If no date range is provided,
    // default query window to latest 24 hours.
    LocalDateTime endDate = request.getEndDate() != null
        ? request.getEndDate()
        : LocalDateTime.now();

    LocalDateTime startDate = request.getStartDate() != null
        ? request.getStartDate()
        : endDate.minusDays(1);

    List<SensorMetric> dateFilteredMetrics = sensorMetricRepository.findByRecordedAtBetween(
        startDate,
        endDate);

    // Apply optional sensor filtering only when
    // specific sensor IDs are provided.
    List<SensorMetric> sensorFilteredMetrics = (request.getSensorIds() != null
        && !request.getSensorIds().isEmpty())
            ? dateFilteredMetrics.stream()
                .filter(metric -> request.getSensorIds()
                    .contains(metric.getSensorId()))
                .toList()
            : dateFilteredMetrics;

    // Filter metrics by selected metric types
    // before statistic aggregation.
    List<SensorMetric> filteredMetrics = sensorFilteredMetrics.stream()
        .filter(metric -> request.getMetricTypes()
            .contains(metric.getMetricType()))
        .toList();

    // Calculate requested statistic independently
    // for each selected metric type.
    return request.getMetricTypes()
        .stream()
        .map(metricType -> {

          List<Double> values = filteredMetrics.stream()
              .filter(metric -> metric.getMetricType()
                  .equals(metricType))
              .map(SensorMetric::getMetricValue)
              .toList();

          Double result = roundToTwoDecimals(
              calculateStatistic(
                  values,
                  request.getStatisticType()));

          return new MetricQueryResponse(
              metricType,
              result,
              !values.isEmpty());
        }).toList();
  }

  // Calculates requested aggregation statistic
  // for the provided metric values.
  private Double calculateStatistic(
      List<Double> values,
      StatisticType statisticType) {

    // Return default numeric value when
    // no matching metric data exists.
    if (values.isEmpty()) {
      return 0.0;
    }

    return switch (statisticType) {

      case AVG ->
        values.stream()
            .mapToDouble(Double::doubleValue)
            .average()
            .orElse(0.0);

      case MIN ->
        values.stream()
            .mapToDouble(Double::doubleValue)
            .min()
            .orElse(0.0);

      case MAX ->
        values.stream()
            .mapToDouble(Double::doubleValue)
            .max()
            .orElse(0.0);

      case SUM ->
        values.stream()
            .mapToDouble(Double::doubleValue)
            .sum();
    };
  }

  // Rounds aggregated metric values
  // for cleaner dashboard presentation.
  private Double roundToTwoDecimals(Double value) {
    return BigDecimal.valueOf(value)
        .setScale(2, RoundingMode.HALF_UP)
        .doubleValue();
  }
}