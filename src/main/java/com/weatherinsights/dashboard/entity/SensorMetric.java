package com.weatherinsights.dashboard.entity;

import com.weatherinsights.dashboard.enums.MetricType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import java.time.LocalDateTime;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "sensor_metrics", indexes = {
    @Index(name = "idx_sensor_id", columnList = "sensor_id"),
    @Index(name = "idx_recorded_at", columnList = "recorded_at")
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class SensorMetric {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;

  @Column(name = "sensor_id", nullable = false)
  private String sensorId;

  @Enumerated(EnumType.STRING)
  @Column(name = "metric_type", nullable = false)
  private MetricType metricType;

  @Column(name = "metric_value", nullable = false)
  private Double metricValue;

  @Column(name = "recorded_at", nullable = false)
  private LocalDateTime recordedAt;
}