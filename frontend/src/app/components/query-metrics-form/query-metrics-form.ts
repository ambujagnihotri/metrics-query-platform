import { Component } from '@angular/core';
import { FormBuilder, FormGroup, ReactiveFormsModule, Validators } from '@angular/forms';

import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatSelectModule } from '@angular/material/select';
import { MatDatepickerModule } from '@angular/material/datepicker';
import { MatNativeDateModule } from '@angular/material/core';
import { MatIconModule } from '@angular/material/icon';
import { MetricService } from '../../core/services/metric.service';
import { MatSnackBar, MatSnackBarModule } from '@angular/material/snack-bar';
import { finalize } from 'rxjs';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';

@Component({
  selector: 'app-query-metrics-form',
  imports: [
    ReactiveFormsModule,
    MatFormFieldModule,
    MatInputModule,
    MatSelectModule,
    MatButtonModule,
    MatDatepickerModule,
    MatNativeDateModule,
    MatIconModule,
    MatSnackBarModule,
    MatProgressSpinnerModule,
  ],
  templateUrl: './query-metrics-form.html',
  styleUrl: './query-metrics-form.css',
})
export class QueryMetricsForm {
  constructor(
    private fb: FormBuilder,
    private metricService: MetricService,
    private snackBar: MatSnackBar,
  ) {
    this.queryForm = this.fb.group({
      sensorIds: [''],
      metricTypes: [[], Validators.required],
      statisticType: ['AVG'],
      startDate: [''],
      endDate: [''],
    });
  }

  queryForm!: FormGroup;
  metricTypes = ['TEMPERATURE', 'HUMIDITY', 'PRESSURE', 'WIND_SPEED'];
  statisticTypes = ['AVG', 'MIN', 'MAX', 'SUM'];
  isLoading = false;

  // Builds query request payload from form values
  // and applies optional date range filters.
  submitQuery(): void {
    const validationError = this.getDateRangeValidationError();

    if (validationError) {
      this.snackBar.open(validationError, 'Close', {
        duration: 3000,
      });
      return;
    }

    const formValue = this.queryForm.value;
    const request = {
      sensorIds: formValue.sensorIds
        ? formValue.sensorIds.split(',').map((sensorId: string) => sensorId.trim())
        : [],
      metricTypes: formValue.metricTypes,
      statisticType: formValue.statisticType,
      startDate: formValue.startDate ? this.convertToStartOfDay(formValue.startDate) : null,
      endDate: formValue.endDate ? this.convertToEndOfDay(formValue.endDate) : null,
    };

    this.isLoading = true;
    this.metricService
      .queryMetrics(request)
      .pipe(
        finalize(() => {
          this.isLoading = false;
        }),
      )
      .subscribe({
        next: (response) => {
          this.metricService.setQueryResults(response);
          this.snackBar.open('Query completed successfully', 'Close', {
            duration: 3000,
          });
        },
        error: (error) => {
          console.error('Error querying metrics', error);
          this.snackBar.open('Failed to query metrics', 'Close', {
            duration: 3000,
          });
        },
      });
  }

  // Converts selected date to beginning of day
  // to ensure full-day metric querying.
  private convertToStartOfDay(date: Date): string {
    const startDate = new Date(date);
    startDate.setHours(0, 0, 0, 0);
    return startDate.toISOString();
  }

  // Converts selected date to end of day
  // so the complete final day is included
  // in query results.
  private convertToEndOfDay(date: Date): string {
    const endDate = new Date(date);
    endDate.setHours(23, 59, 59, 999);
    return endDate.toISOString();
  }

  // Validates date ranges only when both dates
  // are provided. Partial date filters are allowed
  // to support flexible querying behavior.
  private getDateRangeValidationError(): string | null {
    const startDate = this.queryForm.value.startDate;
    const endDate = this.queryForm.value.endDate;
    if (!startDate || !endDate) {
      return null;
    }

    const start = new Date(startDate);
    const end = new Date(endDate);
    if (start > end) {
      return 'Start date cannot be after end date';
    }

    const millisecondsDifference = end.getTime() - start.getTime();
    const daysDifference = millisecondsDifference / (1000 * 60 * 60 * 24);
    if (daysDifference > 31) {
      return 'Date range cannot exceed 31 days';
    }

    return null;
  }
}
