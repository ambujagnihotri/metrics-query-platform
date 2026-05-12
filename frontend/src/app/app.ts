import { Component } from '@angular/core';
import { MatCardModule } from '@angular/material/card';
import { CreateMetricForm } from './components/create-metric-form/create-metric-form';
import { QueryMetricsForm } from './components/query-metrics-form/query-metrics-form';
import { MetricsResults } from './components/metrics-results/metrics-results';

@Component({
  selector: 'app-root',
  imports: [MatCardModule, CreateMetricForm, QueryMetricsForm, MetricsResults],
  templateUrl: './app.html',
  styleUrl: './app.css',
})
export class App {}
