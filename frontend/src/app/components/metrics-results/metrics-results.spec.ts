import { ComponentFixture, TestBed } from '@angular/core/testing';

import { MetricsResults } from './metrics-results';

describe('MetricsResults', () => {
  let component: MetricsResults;
  let fixture: ComponentFixture<MetricsResults>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [MetricsResults],
    }).compileComponents();

    fixture = TestBed.createComponent(MetricsResults);
    component = fixture.componentInstance;
    await fixture.whenStable();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
