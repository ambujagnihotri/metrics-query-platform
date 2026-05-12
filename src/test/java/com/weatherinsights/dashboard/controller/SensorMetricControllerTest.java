package com.weatherinsights.dashboard.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.weatherinsights.dashboard.dto.CreateMetricRequest;
import com.weatherinsights.dashboard.dto.MetricQueryRequest;
import com.weatherinsights.dashboard.dto.MetricQueryResponse;
import com.weatherinsights.dashboard.enums.MetricType;
import com.weatherinsights.dashboard.enums.StatisticType;
import com.weatherinsights.dashboard.service.SensorMetricService;
import java.util.List;
import java.util.Objects;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(SensorMetricController.class)
class SensorMetricControllerTest {

  @Autowired
  private MockMvc mockMvc;

  @Autowired
  private ObjectMapper objectMapper;

  @MockitoBean
  private SensorMetricService sensorMetricService;

  @Test
  void shouldCreateMetricSuccessfully() throws Exception {

    CreateMetricRequest request = CreateMetricRequest.builder()
        .sensorId("sensor-1")
        .metricType(MetricType.TEMPERATURE)
        .metricValue(25.5)
        .build();

    doNothing().when(sensorMetricService)
        .createMetric(any(CreateMetricRequest.class));

    mockMvc.perform(post("/api/v1/metrics")
        .contentType(
            Objects.requireNonNull(MediaType.APPLICATION_JSON))
        .content(
            Objects.requireNonNull(
                objectMapper.writeValueAsString(request))))
        .andExpect(status().isCreated());
  }

  @Test
  void shouldQueryMetricsSuccessfully() throws Exception {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .metricTypes(List.of(MetricType.TEMPERATURE))
        .statisticType(StatisticType.AVG)
        .build();

    MetricQueryResponse response = new MetricQueryResponse(
        MetricType.TEMPERATURE,
        25.0,
        true);

    when(sensorMetricService.queryMetrics(any(MetricQueryRequest.class)))
        .thenReturn(List.of(response));

    mockMvc.perform(post("/api/v1/metrics/query")
        .contentType(
            Objects.requireNonNull(MediaType.APPLICATION_JSON))
        .content(
            Objects.requireNonNull(
                objectMapper.writeValueAsString(request))))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].metricType")
            .value("TEMPERATURE"))
        .andExpect(jsonPath("$[0].value")
            .value(25.0))
        .andExpect(jsonPath("$[0].hasData")
            .value(true));
  }

  @Test
  void shouldReturnBadRequestWhenMetricTypesMissing() throws Exception {

    MetricQueryRequest request = MetricQueryRequest.builder()
        .statisticType(StatisticType.AVG)
        .build();

    mockMvc.perform(post("/api/v1/metrics/query")
        .contentType(
            Objects.requireNonNull(MediaType.APPLICATION_JSON))
        .content(
            Objects.requireNonNull(
                objectMapper.writeValueAsString(request))))
        .andExpect(status().isBadRequest());
  }
}