import { TestBed } from '@angular/core/testing';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { provideHttpClient } from '@angular/common/http';

import { MetricService } from './metric.service';

describe('MetricService', () => {
  let service: MetricService;
  let httpMock: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [MetricService, provideHttpClient(), provideHttpClientTesting()],
    });

    service = TestBed.inject(MetricService);

    httpMock = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpMock.verify();
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should call createMetric API', () => {
    const requestPayload = {
      sensorId: 'sensor-1',
      metricType: 'TEMPERATURE',
      metricValue: 25.5,
    };

    service.createMetric(requestPayload).subscribe();

    const request = httpMock.expectOne('/api/v1/metrics');

    expect(request.request.method).toBe('POST');

    expect(request.request.body).toEqual(requestPayload);

    request.flush({});
  });

  it('should call queryMetrics API', () => {
    const requestPayload = {
      sensorIds: [],
      metricTypes: ['TEMPERATURE'],
      statisticType: 'AVG',
      startDate: null,
      endDate: null,
    };

    const mockResponse = [
      {
        metricType: 'TEMPERATURE',
        value: 25.0,
        hasData: true,
      },
    ];

    service.queryMetrics(requestPayload).subscribe((response) => {
      expect(response).toEqual(mockResponse);
    });

    const request = httpMock.expectOne('/api/v1/metrics/query');

    expect(request.request.method).toBe('POST');

    expect(request.request.body).toEqual(requestPayload);

    request.flush(mockResponse);
  });

  it('should update queryResults observable', async () => {
    const mockResults = [
      {
        metricType: 'TEMPERATURE',
        value: 25.0,
        hasData: true,
      },
    ];

    service.setQueryResults(mockResults);

    service.queryResults$.subscribe((results) => {
      expect(results).toEqual(mockResults);
    });
  });
});
