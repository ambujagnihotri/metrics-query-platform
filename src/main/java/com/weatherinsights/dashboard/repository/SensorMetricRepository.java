package com.weatherinsights.dashboard.repository;

import com.weatherinsights.dashboard.entity.SensorMetric;
import java.time.LocalDateTime;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface SensorMetricRepository extends JpaRepository<SensorMetric, Long> {

  List<SensorMetric> findByRecordedAtBetween(
      LocalDateTime startDate,
      LocalDateTime endDate);
}
