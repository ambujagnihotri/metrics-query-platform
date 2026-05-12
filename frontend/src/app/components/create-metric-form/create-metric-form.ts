import { Component } from '@angular/core';

import { FormBuilder, FormGroup, ReactiveFormsModule, Validators } from '@angular/forms';

import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatSelectModule } from '@angular/material/select';
import { MetricService } from '../../core/services/metric.service';
import { MatSnackBar, MatSnackBarModule } from '@angular/material/snack-bar';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { finalize } from 'rxjs';

@Component({
  selector: 'app-create-metric-form',

  imports: [
    ReactiveFormsModule,
    MatFormFieldModule,
    MatInputModule,
    MatSelectModule,
    MatButtonModule,
    MatSnackBarModule,
    MatProgressSpinnerModule,
  ],

  templateUrl: './create-metric-form.html',
  styleUrl: './create-metric-form.css',
})
export class CreateMetricForm {
  constructor(
    private fb: FormBuilder,
    private metricService: MetricService,
    private snackBar: MatSnackBar,
  ) {
    this.createMetricForm = this.fb.group({
      sensorId: ['', Validators.required],
      metricType: ['', Validators.required],
      metricValue: [null, Validators.required],
    });
  }

  metricTypes = ['TEMPERATURE', 'HUMIDITY', 'PRESSURE', 'WIND_SPEED'];
  isLoading = false;

  createMetricForm!: FormGroup;

  // Submits validated metric data to backend API
  // and resets form after successful creation.
  submitMetric(): void {
    if (this.createMetricForm.invalid) {
      return;
    }

    this.isLoading = true;
    this.metricService
      .createMetric(this.createMetricForm.value)
      .pipe(
        finalize(() => {
          this.isLoading = false;
        }),
      )
      .subscribe({
        next: () => {
          this.snackBar.open('Metric created successfully', 'Close', {
            duration: 3000,
          });
          this.createMetricForm.reset();
        },

        error: (error) => {
          console.error('Error creating metric', error);
          this.snackBar.open('Failed to create metric', 'Close', {
            duration: 3000,
          });
        },
      });
  }
}
