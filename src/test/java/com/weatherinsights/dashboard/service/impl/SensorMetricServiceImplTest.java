package com.weatherinsights.dashboard.service.impl;

import com.weatherinsights.dashboard.dto.MetricQueryRequest;
import com.weatherinsights.dashboard.dto.MetricQueryResponse;
import com.weatherinsights.dashboard.entity.SensorMetric;
import com.weatherinsights.dashboard.enums.MetricType;
import com.weatherinsights.dashboard.enums.StatisticType;
import com.weatherinsights.dashboard.repository.SensorMetricRepository;
import java.time.LocalDateTime;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SensorMetricServiceImplTest {

  @Mock
  private SensorMetricRepository sensorMetricRepository;

  @InjectMocks
  private SensorMetricServiceImpl sensorMetricService;

  private SensorMetric temperatureMetric1;
  private SensorMetric temperatureMetric2;
  private SensorMetric humidityMetric;

  @BeforeEach
  void setUp() {

    temperatureMetric1 = SensorMetric.builder()
        .sensorId("sensor-1")
        .metricType(MetricType.TEMPERATURE)
        .metricValue(20.0)
        .recordedAt(LocalDateTime.now().minusHours(2))
        .build();

    temperatureMetric2 = SensorMetric.builder()
        .sensorId("sensor-2")
        .metricType(MetricType.TEMPERATURE)
        .metricValue(30.0)
        .recordedAt(LocalDateTime.now().minusHours(1))
        .build();

    humidityMetric = SensorMetric.builder()
        .sensorId("sensor-1")
        .metricType(MetricType.HUMIDITY)
        .metricValue(60.0)
        .recordedAt(LocalDateTime.now().minusHours(3))
        .build();
  }

  @Test
  void shouldCalculateAverageAggregationCorrectly() {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.AVG)
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of(temperatureMetric1, temperatureMetric2));

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    assertThat(responses).hasSize(1);

    MetricQueryResponse response = responses.get(0);

    assertThat(response.getMetricType())
        .isEqualTo(MetricType.TEMPERATURE);

    assertThat(response.getValue())
        .isEqualTo(25.0);

    assertThat(response.getHasData())
        .isTrue();
  }

  @Test
  void shouldCalculateMinAggregationCorrectly() {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.MIN)
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of(temperatureMetric1, temperatureMetric2));

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    assertThat(responses.get(0).getValue())
        .isEqualTo(20.0);
  }

  @Test
  void shouldCalculateMaxAggregationCorrectly() {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.MAX)
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of(temperatureMetric1, temperatureMetric2));

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    assertThat(responses.get(0).getValue())
        .isEqualTo(30.0);
  }

  @Test
  void shouldCalculateSumAggregationCorrectly() {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.SUM)
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of(temperatureMetric1, temperatureMetric2));

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    assertThat(responses.get(0).getValue())
        .isEqualTo(50.0);
  }

  @Test
  void shouldFilterBySensorIdsCorrectly() {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .sensorIds(List.of("sensor-1"))
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.AVG)
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of(
            temperatureMetric1,
            temperatureMetric2,
            humidityMetric));

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    assertThat(responses.get(0).getValue())
        .isEqualTo(20.0);
  }

  @Test
  void shouldReturnHasDataFalseWhenNoMetricsExist() {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.AVG)
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of());

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    MetricQueryResponse response = responses.get(0);

    assertThat(response.getValue())
        .isEqualTo(0.0);

    assertThat(response.getHasData())
        .isFalse();
  }

  @Test
  void shouldRoundValuesToTwoDecimalPlaces() {

    SensorMetric metric1 = SensorMetric.builder()
        .sensorId("sensor-1")
        .metricType(MetricType.TEMPERATURE)
        .metricValue(10.555)
        .recordedAt(LocalDateTime.now())
        .build();

    SensorMetric metric2 = SensorMetric.builder()
        .sensorId("sensor-2")
        .metricType(MetricType.TEMPERATURE)
        .metricValue(10.555)
        .recordedAt(LocalDateTime.now())
        .build();

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.AVG)
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of(metric1, metric2));

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    assertThat(responses.get(0).getValue())
        .isEqualTo(10.56);
  }

  @Test
  void shouldFilterMetricsWithinDateRange() {

    SensorMetric recentMetric1 = SensorMetric.builder()
        .sensorId("sensor-1")
        .metricType(MetricType.TEMPERATURE)
        .metricValue(20.0)
        .recordedAt(LocalDateTime.now().minusHours(2))
        .build();

    SensorMetric recentMetric2 = SensorMetric.builder()
        .sensorId("sensor-2")
        .metricType(MetricType.TEMPERATURE)
        .metricValue(30.0)
        .recordedAt(LocalDateTime.now().minusHours(1))
        .build();

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.AVG)
        .startDate(LocalDateTime.now().minusDays(1))
        .endDate(LocalDateTime.now())
        .build();

    when(sensorMetricRepository.findByRecordedAtBetween(any(), any()))
        .thenReturn(List.of(
            recentMetric1,
            recentMetric2));

    List<MetricQueryResponse> responses = sensorMetricService.queryMetrics(request);

    assertThat(responses.get(0).getValue())
        .isEqualTo(25.0);
  }
}