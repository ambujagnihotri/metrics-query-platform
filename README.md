# Weather Insights Dashboard

## Overview

Weather Insights Dashboard is a full-stack application designed to ingest, query, and analyse weather sensor metrics.

The application supports:

- Creating weather sensor metrics
- Querying metrics using aggregation operations
- Filtering by sensor IDs
- Filtering by date ranges
- Viewing aggregated results through a responsive dashboard UI

The application is implemented using:

- Backend: Java, Spring Boot REST API
- Frontend: Angular
- Testing: JUnit, Mockito, Vitest

The Angular frontend is packaged into the Spring Boot application to simplify execution and evaluation.

---

# Technology Stack

## Backend

- Java 17
- Spring Boot 3
- Spring Web
- Spring Data JPA
- SpringDoc OpenAPI (Swagger UI)
- H2 Database
- Maven
- JUnit 5
- Mockito

## Frontend

- Angular
- TypeScript
- Angular Material
- RxJS
- Vitest

---

# Project Structure

```text
weather-insights-dashboard
├── frontend
│   ├── src
│   ├── dist
│   └── package.json
│
├── src/main/java
├── src/main/resources/static
├── src/test/java
├── pom.xml
└── README.md
```

---

# Application Features

## Metric Creation

Users can create weather metrics with:

- Sensor ID
- Metric Type
- Metric Value

Supported metric types:

- TEMPERATURE
- HUMIDITY
- PRESSURE
- WIND_SPEED

---

## Metric Querying

Users can query metrics using:

- Aggregation type

  - AVG
  - MIN
  - MAX
  - SUM

- Sensor filtering

- Date range filtering

- Multiple metric type selection

---

# Architectural Decisions

## Layered Backend Architecture

The backend follows a layered architecture:

- Controller layer
- Service layer
- Repository layer

This improves:

- Maintainability
- Testability
- Separation of concerns

---

## DTO and Entity Separation

DTOs are used for API contracts while entities represent database persistence models.

This avoids exposing internal persistence models directly through APIs.

---

## Service-Layer Aggregation

Metric aggregation logic is implemented in the service layer instead of database-specific aggregation queries.

Reasoning:

- Simpler implementation for assessment scope
- Easier unit testing
- Improved readability
- Centralized business logic

---

## Angular Standalone Components

Angular standalone components were used to reduce module complexity and align with modern Angular practices.

---

## Shared Reactive State

RxJS `BehaviorSubject` is used to share query results between dashboard components.

This provides:

- Lightweight state management
- Loose component coupling
- Simpler implementation compared to heavier state libraries

---

## Frontend Packaging Strategy

The Angular frontend is packaged into Spring Boot static resources.

This allows the application to run using a single command:

```bash
mvn spring-boot:run
```

This approach simplifies:

- Evaluation
- Setup
- Deployment

---

# Validation Rules

## Backend Validation

- Required request validation
- Metric type validation
- Numeric value validation

## Frontend Validation

- Required field validation
- Date range validation
- Maximum 31-day query window validation

Validation behavior was manually verified during end-to-end UI testing.

---

# Testing Strategy

## Backend Testing

Implemented:

- Service layer unit tests
- Controller integration tests
- Aggregation logic tests
- Filtering tests
- Request validation tests

### Backend Test Coverage Areas

- AVG aggregation
- MIN aggregation
- MAX aggregation
- SUM aggregation
- Sensor filtering
- Date filtering
- Empty result handling
- Rounding behavior

---

## Frontend Testing

Implemented using Vitest.

### Frontend Test Coverage Areas

- Component creation
- Reactive form behavior and validation
- Service invocation
- Query request generation
- API service testing
- Shared state testing

### Frontend Coverage Summary

- 21 frontend tests passing
- 80%+ statement coverage
- 83%+ branch coverage

---

# Running the Application

## Prerequisites

Install the following tools:

- Java 17
- Maven

Additional frontend tooling is only required for frontend development:

- Node.js
- Angular CLI

---

## Application Startup

The Angular frontend is already packaged into the Spring Boot application.

Clone the repository and run the application from the project root:

```bash
mvn spring-boot:run
```

Open the application at:

```text
http://localhost:8080
```

---

## Verify Application Startup

After startup, the following should be available:

### Application UI

```text
http://localhost:8080
```

### Swagger UI

```text
http://localhost:8080/swagger-ui/index.html
```

### H2 Database Console

```text
http://localhost:8080/h2-console
```

Connection details:

```text
JDBC URL: jdbc:h2:file:./data/weatherdb
Username: sa
Password:
```

---

# Backend Testing

From project root:

```bash
mvn clean test
```

---

# Frontend Development Mode

If frontend development is needed:

```bash
cd frontend
npm install
ng serve
```

Open:

```text
http://localhost:4200
```

---

# Frontend Testing

From frontend folder:

```bash
ng test --coverage
```

---

# API Endpoints

Complete API documentation and request testing are also available through Swagger UI.

## Create Metric

```http
POST /api/v1/metrics
```

### Example Request

```json
{
  "sensorId": "sensor-1",
  "metricType": "TEMPERATURE",
  "metricValue": 25.5
}
```

---

## Query Metrics

```http
POST /api/v1/metrics/query
```

### Example Request

```json
{
  "sensorIds": ["sensor-1", "sensor-2"],
  "metricTypes": ["TEMPERATURE", "PRESSURE"],
  "statisticType": "AVG",
  "startDate": "2026-05-01T00:00:00",
  "endDate": "2026-05-12T23:59:59"
}
```

---

# Assumptions and Tradeoffs

## In-Memory Aggregation

Aggregation operations are currently performed in memory after retrieving filtered metrics.

For large-scale production systems, database-level aggregation queries would likely be preferable for performance optimization.

---

## Simplified State Management

RxJS BehaviorSubject was chosen instead of NgRx to keep the implementation lightweight and appropriate for the assessment scope.

---

# Future Enhancements

Potential future improvements:

- Database-level aggregation optimization
- Authentication and authorization
- Docker support
- CI/CD pipeline integration
- Pagination and large dataset optimization
- Chart visualizations
- Real-time streaming updates
- Multi-page Angular routing

---

# Notes

- The application uses a file-based H2 database configuration so that metric data persists across application restarts.
- Frontend production files are included inside Spring Boot static resources.

---

# Author

Ambuj Agnihotri
