package com.weatherinsights.dashboard.controller;

import com.weatherinsights.dashboard.dto.CreateMetricRequest;
import com.weatherinsights.dashboard.dto.MetricQueryRequest;
import com.weatherinsights.dashboard.dto.MetricQueryResponse;
import com.weatherinsights.dashboard.service.SensorMetricService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/metrics")
@RequiredArgsConstructor
public class SensorMetricController {

  private final SensorMetricService sensorMetricService;

  @PostMapping
  @ResponseStatus(HttpStatus.CREATED)
  public void createMetric(
      @Valid @RequestBody CreateMetricRequest request) {

    sensorMetricService.createMetric(request);
  }

  @PostMapping("/query")
  public List<MetricQueryResponse> queryMetrics(
      @Valid @RequestBody MetricQueryRequest request) {

    return sensorMetricService.queryMetrics(request);
  }
}
