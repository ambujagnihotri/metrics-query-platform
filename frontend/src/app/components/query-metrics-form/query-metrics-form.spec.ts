import { ComponentFixture, TestBed } from '@angular/core/testing';
import { of } from 'rxjs';
import { vi } from 'vitest';

import { QueryMetricsForm } from './query-metrics-form';
import { MetricService } from '../../core/services/metric.service';
import { MatSnackBar } from '@angular/material/snack-bar';

describe('QueryMetricsForm', () => {
  let component: QueryMetricsForm;
  let fixture: ComponentFixture<QueryMetricsForm>;

  let metricServiceSpy: any;
  let snackBarSpy: any;

  beforeEach(async () => {
    metricServiceSpy = {
      queryMetrics: vi.fn(),
      setQueryResults: vi.fn(),
    };

    snackBarSpy = {
      open: vi.fn(),
    };

    await TestBed.configureTestingModule({
      imports: [QueryMetricsForm],
      providers: [
        {
          provide: MetricService,
          useValue: metricServiceSpy,
        },
        {
          provide: MatSnackBar,
          useValue: snackBarSpy,
        },
      ],
    }).compileComponents();

    fixture = TestBed.createComponent(QueryMetricsForm);
    component = fixture.componentInstance;

    fixture.detectChanges();
  });

  it('should create component', () => {
    expect(component).toBeTruthy();
  });

  it('should initialize form with default values', () => {
    expect(component.queryForm.value.statisticType).toBe('AVG');

    expect(component.queryForm.value.metricTypes).toEqual([]);
  });

  it('should require metric types', () => {
    const metricTypesControl = component.queryForm.get('metricTypes');

    metricTypesControl?.setValue([]);

    expect(metricTypesControl?.valid).toBeFalsy();
  });

  it('should make form valid when required fields are provided', () => {
    component.queryForm.patchValue({
      metricTypes: ['TEMPERATURE'],
    });

    expect(component.queryForm.valid).toBeTruthy();
  });

  it('should call queryMetrics service on valid submit', async () => {
    metricServiceSpy.queryMetrics.mockReturnValue(of([]));

    component.queryForm.patchValue({
      sensorIds: 'sensor-1,sensor-2',
      metricTypes: ['TEMPERATURE'],
      statisticType: 'AVG',
    });

    component.submitQuery();

    fixture.detectChanges();
    await fixture.whenStable();

    expect(metricServiceSpy.queryMetrics).toHaveBeenCalledTimes(1);
  });

  it('should split sensorIds correctly', async () => {
    metricServiceSpy.queryMetrics.mockReturnValue(of([]));

    component.queryForm.patchValue({
      sensorIds: 'sensor-1, sensor-2',
      metricTypes: ['TEMPERATURE'],
      statisticType: 'AVG',
    });

    component.submitQuery();

    fixture.detectChanges();
    await fixture.whenStable();

    const requestArgument = metricServiceSpy.queryMetrics.mock.calls[0][0];

    expect(requestArgument.sensorIds).toEqual(['sensor-1', 'sensor-2']);
  });

  it('should call setQueryResults after successful query', async () => {
    const mockResponse = [
      {
        metricType: 'TEMPERATURE',
        value: 25.0,
        hasData: true,
      },
    ];

    metricServiceSpy.queryMetrics.mockReturnValue(of(mockResponse));

    component.queryForm.patchValue({
      metricTypes: ['TEMPERATURE'],
      statisticType: 'AVG',
    });

    component.submitQuery();

    fixture.detectChanges();
    await fixture.whenStable();

    expect(metricServiceSpy.setQueryResults).toHaveBeenCalledWith(mockResponse);
  });
});
