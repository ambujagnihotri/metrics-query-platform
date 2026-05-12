import { Injectable } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable, BehaviorSubject } from 'rxjs';
import { CreateMetricRequest } from '../models/create-metric-request';
import { MetricQueryRequest } from '../models/metric-query-request';
import { MetricQueryResponse } from '../models/metric-query-response';

@Injectable({
  providedIn: 'root',
})
export class MetricService {
  private readonly apiUrl = '/api/v1/metrics';

  // Shared reactive state used to synchronize
  // query results across dashboard components.
  private readonly queryResultsSubject = new BehaviorSubject<MetricQueryResponse[]>([]);

  constructor(private http: HttpClient) {}

  createMetric(request: CreateMetricRequest): Observable<void> {
    return this.http.post<void>(this.apiUrl, request);
  }

  queryMetrics(request: MetricQueryRequest): Observable<MetricQueryResponse[]> {
    return this.http.post<MetricQueryResponse[]>(`${this.apiUrl}/query`, request);
  }

  setQueryResults(results: MetricQueryResponse[]): void {
    this.queryResultsSubject.next(results);
  }

  // Exposes query results as readonly observable
  // to prevent direct external state mutation.
  readonly queryResults$ = this.queryResultsSubject.asObservable();
}
