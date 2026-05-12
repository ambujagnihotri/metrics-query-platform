import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';
import { Observable } from 'rxjs';
import { MetricService } from '../../core/services/metric.service';
import { MetricQueryResponse } from '../../core/models/metric-query-response';

@Component({
  selector: 'app-metrics-results',
  imports: [CommonModule],
  templateUrl: './metrics-results.html',
  styleUrl: './metrics-results.css',
})
export class MetricsResults {
  queryResults$!: Observable<MetricQueryResponse[]>;

  constructor(private metricService: MetricService) {
    this.queryResults$ = this.metricService.queryResults$;
  }
}
