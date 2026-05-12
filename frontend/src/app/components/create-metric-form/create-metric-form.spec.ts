import { ComponentFixture, TestBed } from '@angular/core/testing';
import { of, throwError } from 'rxjs';
import { vi } from 'vitest';

import { CreateMetricForm } from './create-metric-form';
import { MetricService } from '../../core/services/metric.service';
import { MatSnackBar } from '@angular/material/snack-bar';

describe('CreateMetricForm', () => {
  let component: CreateMetricForm;
  let fixture: ComponentFixture<CreateMetricForm>;

  let metricServiceSpy: any;
  let snackBarSpy: any;

  beforeEach(async () => {
    metricServiceSpy = {
      createMetric: vi.fn(),
    };

    snackBarSpy = {
      open: vi.fn(),
    };

    await TestBed.configureTestingModule({
      imports: [CreateMetricForm],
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

    fixture = TestBed.createComponent(CreateMetricForm);
    component = fixture.componentInstance;

    fixture.detectChanges();
  });

  it('should create component', () => {
    expect(component).toBeTruthy();
  });

  it('should initialize form as invalid', () => {
    expect(component.createMetricForm.valid).toBeFalsy();
  });

  it('should validate required form fields', () => {
    const form = component.createMetricForm;

    expect(form.get('sensorId')?.valid).toBeFalsy();

    expect(form.get('metricType')?.valid).toBeFalsy();

    expect(form.get('metricValue')?.valid).toBeFalsy();
  });

  it('should make form valid when all required fields are populated', () => {
    component.createMetricForm.setValue({
      sensorId: 'sensor-1',
      metricType: 'TEMPERATURE',
      metricValue: 25.5,
    });

    expect(component.createMetricForm.valid).toBeTruthy();
  });

  it('should call createMetric service on valid submit', async () => {
    metricServiceSpy.createMetric.mockReturnValue(of({}));

    component.createMetricForm.setValue({
      sensorId: 'sensor-1',
      metricType: 'TEMPERATURE',
      metricValue: 25.5,
    });

    component.submitMetric();

    fixture.detectChanges();
    await fixture.whenStable();

    expect(metricServiceSpy.createMetric).toHaveBeenCalledTimes(1);
  });

  it('should not call service when form is invalid', () => {
    component.createMetricForm.setValue({
      sensorId: '',
      metricType: '',
      metricValue: null,
    });

    component.submitMetric();

    expect(metricServiceSpy.createMetric).not.toHaveBeenCalled();
  });

  it('should reset form after successful submission', async () => {
    metricServiceSpy.createMetric.mockReturnValue(of({}));

    component.createMetricForm.setValue({
      sensorId: 'sensor-1',
      metricType: 'TEMPERATURE',
      metricValue: 25.5,
    });

    component.submitMetric();

    fixture.detectChanges();
    await fixture.whenStable();

    expect(component.createMetricForm.pristine).toBeTruthy();
  });
});
