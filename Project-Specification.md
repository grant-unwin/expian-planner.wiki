# ETL System Project Specification

## Executive Summary

A modular, extensible ETL system built in Node.js/TypeScript that transforms data from spreadsheets (XLSX/CSV) into a structured booking system database. The system uses JSON-based configuration files to define transformation chains, supports visual representation of data flows, and includes comprehensive validation and error handling.

## System Hierarchy

```
Project (Complete ETL Migration)
  └── Stage (Execution Phase - e.g., "Import Customers")
      └── Chain (Field Mapping Pipeline)
          └── Mappers (Transformation Steps)
```

## Core Architecture

### Core Interfaces

```typescript
interface IDataSource {
  id: string;
  type: 'xlsx_sheet' | 'csv' | 'destination_table';
  config: Record<string, any>;
  getSchema(): Promise<SchemaDefinition>;
  getData(options: DataOptions): AsyncIterableIterator<DataRow>;
}

interface IMapper<TInput = any, TOutput = any, TConfig = any> {
  id: string;
  type: string;
  version: string;
  config: TConfig;
  inputs: InputDefinition[];
  outputs: OutputDefinition[];
  
  validate(input: TInput): ValidationResult;
  transform(input: TInput): Promise<TOutput>;
  getMetadata(): MapperMetadata;
}

interface IChain {
  id: string;
  source: IDataSource;
  destination: IDestination;
  mappers: IMapper[];
  validate(): Promise<ValidationResult>;
  execute(mode: 'test' | 'preview' | 'live'): Promise<ExecutionResult>;
}

interface IStage {
  id: string;
  name: string;
  order: number;
  chains: IChain[];
  dependsOn: string[];
  execute(mode: ExecutionMode): Promise<StageResult>;
}

interface IETLProject {
  id: string;
  name: string;
  stages: IStage[];
  sources: IDataSource[];
  destinations: IDestination[];
  execute(mode: ExecutionMode): Promise<ProjectResult>;
}
```

## JSON Schema Structure

### Project Configuration Schema

```json
{
  "project": {
    "id": "booking-migration-2024",
    "name": "Concert Booking System Migration",
    "version": "1.0.0",
    "metadata": {
      "author": "Migration Team",
      "created": "2024-01-01T00:00:00Z",
      "description": "Complete migration of legacy booking data"
    },
    "sources": [
      {
        "id": "customers_xlsx",
        "type": "xlsx_sheet",
        "config": {
          "file": "${SOURCE_FILE}",
          "sheet": "Customers",
          "hasHeaders": true,
          "startRow": 2
        }
      },
      {
        "id": "orders_csv",
        "type": "csv",
        "config": {
          "file": "${ORDERS_FILE}",
          "encoding": "utf-8",
          "delimiter": ","
        }
      }
    ],
    "destinations": [
      {
        "id": "customers_table",
        "type": "database_table",
        "table": "customers",
        "etlIdColumn": "etl_id"
      },
      {
        "id": "orders_table",
        "type": "database_table",
        "table": "orders",
        "etlIdColumn": "etl_id"
      }
    ],
    "stages": [
      {
        "id": "stage_1",
        "name": "Customer Import",
        "description": "Import all customer master data",
        "order": 1,
        "chains": [
          {
            "id": "customer_name_chain",
            "name": "Process Customer Names",
            "sourceId": "customers_xlsx",
            "destinationId": "customers_table",
            "sourceField": "fullName",
            "mappers": [
              {
                "id": "split_name",
                "type": "splitter",
                "config": {
                  "delimiter": " ",
                  "outputs": ["firstName", "lastName"]
                }
              },
              {
                "id": "format_first",
                "type": "titleCase",
                "input": "firstName",
                "destinationField": "forename"
              },
              {
                "id": "format_last",
                "type": "titleCase",
                "input": "lastName",
                "destinationField": "surname"
              }
            ]
          },
          {
            "id": "customer_email_chain",
            "name": "Process Customer Emails",
            "sourceId": "customers_xlsx",
            "destinationId": "customers_table",
            "sourceField": "email",
            "mappers": [
              {
                "type": "lowercase"
              },
              {
                "type": "emailValidator"
              }
            ],
            "destinationField": "email_address"
          },
          {
            "id": "customer_phone_chain",
            "name": "Process Phone Numbers",
            "sourceId": "customers_xlsx",
            "destinationId": "customers_table",
            "sourceField": "phone",
            "mappers": [
              {
                "type": "phoneNormalizer",
                "config": {
                  "defaultCountryCode": "+44"
                }
              },
              {
                "type": "phoneValidator"
              }
            ],
            "destinationField": "phone_number"
          }
        ]
      },
      {
        "id": "stage_2",
        "name": "Order Import",
        "description": "Import orders with customer references",
        "order": 2,
        "dependsOn": ["stage_1"],
        "chains": [
          {
            "id": "order_customer_ref_chain",
            "name": "Link Orders to Customers",
            "sourceId": "orders_csv",
            "destinationId": "orders_table",
            "sourceField": "customer_id",
            "mappers": [
              {
                "type": "etlIdLookup",
                "config": {
                  "lookupTable": "customers_table",
                  "lookupField": "etl_id"
                }
              }
            ],
            "destinationField": "customer_id"
          },
          {
            "id": "order_amount_chain",
            "name": "Process Order Amounts",
            "sourceId": "orders_csv",
            "destinationId": "orders_table",
            "sourceField": "amount",
            "mappers": [
              {
                "type": "stringToNumber"
              },
              {
                "type": "currencyConverter",
                "config": {
                  "from": "USD",
                  "to": "GBP"
                }
              }
            ],
            "destinationField": "amount_gbp"
          }
        ]
      }
    ]
  }
}
```

## Mapper Library

### Complete Mapper Categories

#### 1. String Transformation Mappers
- **TitleCase**: Converts to title case
- **UpperCase**: Converts to uppercase
- **LowerCase**: Converts to lowercase
- **Trim**: Removes whitespace
- **PadLeft/PadRight**: Adds padding
- **Substring**: Extracts substring
- **Replace**: Simple string replacement
- **RegexReplace**: Pattern-based replacement
- **Concatenate**: Joins multiple strings
- **Split**: Splits string into array
- **Join**: Joins array into string

#### 2. Validation Mappers
- **EmailValidator**: Validates email format
- **PhoneValidator**: Validates phone numbers
- **PostcodeValidator**: UK/US postcode validation
- **LengthValidator**: Min/max length check
- **RegexValidator**: Custom pattern validation
- **NumericRangeValidator**: Number range validation
- **DateRangeValidator**: Date range validation
- **RequiredFieldValidator**: Non-null check
- **UniqueValidator**: Checks uniqueness
- **URLValidator**: Validates URL format

#### 3. Type Conversion Mappers
- **StringToNumber**: Parse string to number
- **StringToDate**: Parse string to date
- **StringToBoolean**: Parse string to boolean
- **NumberToString**: Format number as string
- **DateToString**: Format date as string
- **JSONParser**: Parse JSON string
- **JSONStringify**: Convert to JSON string
- **Base64Encode/Decode**: Base64 conversion
- **CSVToArray**: Parse CSV string
- **ArrayToCSV**: Convert array to CSV

#### 4. Data Enhancement Mappers
- **APIHydrator**: Fetch data from external API
- **DatabaseLookup**: Query database for data
- **GeocodingMapper**: Convert address to coordinates
- **AddressNormalizer**: Standardize addresses
- **HashGenerator**: Generate hashes (MD5, SHA)
- **UUIDGenerator**: Generate unique IDs
- **SequenceGenerator**: Generate sequential IDs
- **RandomGenerator**: Generate random values

#### 5. Business Logic Mappers
- **PriceCalculator**: Calculate prices with tax
- **TaxCalculator**: Calculate tax amounts
- **CurrencyConverter**: Convert between currencies
- **AgeCalculator**: Calculate age from DOB
- **DateDifferenceCalculator**: Days between dates
- **BusinessDaysCalculator**: Working days calculation
- **DiscountCalculator**: Apply discount rules
- **RoundingMapper**: Round numbers

#### 6. Conditional Mappers
- **ConditionalMapper**: If-then-else logic
- **SwitchMapper**: Multiple condition branching
- **DefaultValueMapper**: Set default if null
- **CoalesceMapper**: First non-null value
- **NullIfMapper**: Set null on condition
- **FilterMapper**: Filter based on condition

#### 7. ETL-Specific Mappers
- **ETLIdLookup**: Resolve foreign keys via ETL IDs
- **CrossReferenceMapper**: Link between tables
- **DuplicateDetector**: Find duplicate records
- **MergeMapper**: Merge multiple sources
- **AggregateMapper**: Sum, count, average
- **PivotMapper**: Pivot table transformation

## Visual Builder Architecture

### Component Overview

```mermaid
graph TB
    subgraph "Main Application"
        A[Project Explorer] --> B[Stage Manager]
        B --> C[Chain Canvas]
        C --> D[Mapper Library]
        E[Test Runner] --> C
        F[Data Preview] --> C
        G[Configuration Panel] --> C
    end
    
    subgraph "Canvas Components"
        C --> H[Source Nodes]
        C --> I[Mapper Nodes]
        C --> J[Destination Nodes]
        C --> K[Connection Lines]
    end
    
    subgraph "Support Tools"
        L[Validation Engine]
        M[Execution Monitor]
        N[Error Reporter]
    end
```

### UI Component Descriptions

#### 1. Project Explorer (Left Sidebar)
**Tree View Structure**
- Shows Project → Stages → Chains hierarchy
- Drag-and-drop reordering of stages
- Status indicators (configured, validated, executed)
- Quick actions (duplicate, delete, test)
- Search and filter capabilities

**Stage Dependencies Visualization**
- Visual dependency graph between stages
- Automatic cycle detection
- Execution order preview
- Dependency validation

#### 2. Stage Manager (Top Panel)
**Stage Configuration**
- Name, description, execution order
- Dependency selection
- Parallel execution settings
- Rollback configuration
- Stage-level environment variables

**Stage Execution Controls**
- Run individual stage
- Run with dependencies
- Preview mode selector
- Progress indicators
- Pause/resume/cancel options

#### 3. Chain Canvas (Main Area)

**Visual Flow Example**
```mermaid
graph LR
    subgraph "Source Data"
        S1[customers.xlsx<br/>fullName]
        S2[customers.xlsx<br/>email]
    end
    
    subgraph "Mappers"
        M1[Splitter<br/>delimiter: ' ']
        M2[TitleCase]
        M3[TitleCase]
        M4[Lowercase]
        M5[Email Validator]
    end
    
    subgraph "Destination"
        D1[customers.forename]
        D2[customers.surname]
        D3[customers.email_address]
    end
    
    S1 --> M1
    M1 -->|firstName| M2
    M1 -->|lastName| M3
    M2 --> D1
    M3 --> D2
    S2 --> M4
    M4 --> M5
    M5 --> D3
```

**Canvas Features**
- Zoomable and pannable workspace
- Grid snapping for alignment
- Minimap for navigation
- Auto-layout algorithm
- Connection validation (type checking)
- Real-time validation indicators
- Multi-select and bulk operations
- Copy/paste chain segments
- Undo/redo support

#### 4. Mapper Library (Right Sidebar)
**Organization**
- Categorized mapper list
- Search and filter functionality
- Recently used section
- Favorites/bookmarks
- Custom mapper management

**Mapper Information**
- Input/output specifications
- Configuration requirements
- Usage examples
- Performance metrics
- Version information

#### 5. Configuration Panel (Bottom Panel)
**Node Configuration**
- Context-sensitive settings
- Live validation
- Environment variable integration
- Test with sample data
- Configuration templates

**Chain Settings**
- Error handling strategy
- Batch size settings
- Performance tuning
- Logging level
- Retry policies

#### 6. Test Runner (Modal/Overlay)

```mermaid
graph TD
    A[Select Test Mode] --> B{Mode Type}
    B -->|Sample| C[First N Rows]
    B -->|Random| D[Random Sample]
    B -->|Full| E[All Data]
    B -->|Custom| F[User Selection]
    
    C --> G[Run Test]
    D --> G
    E --> G
    F --> G
    
    G --> H[Display Results]
    H --> I[Success Rows]
    H --> J[Failed Rows]
    H --> K[Validation Errors]
```

**Features**
- Row count selector
- Sampling strategy
- Test data upload
- Mock API responses
- Performance profiling
- Memory usage monitoring

#### 7. Data Preview (Split View)
**Visualization**
- Before/after comparison
- Transformation steps
- Error highlighting
- Data type indicators
- Null value handling

**Interactivity**
- Click to trace data flow
- Hover for details
- Export preview data
- Edit and re-test
- Navigate errors

#### 8. Execution Monitor (Status Bar/Dashboard)

```mermaid
graph LR
    subgraph "Execution Pipeline"
        A[Stage 1<br/>✓ Complete] --> B[Stage 2<br/>⚡ Running]
        B --> C[Stage 3<br/>⏸ Waiting]
        C --> D[Stage 4<br/>⏸ Waiting]
    end
    
    subgraph "Metrics"
        E[Rows: 45,231/100,000]
        F[Time: 4m 23s]
        G[Errors: 12]
        H[Speed: 172 rows/sec]
    end
```

**Metrics Display**
- Real-time processing speed
- Memory usage graphs
- Error rate tracking
- ETA calculations
- Resource utilization

## Application Flow

### Project Creation Flow

```mermaid
stateDiagram-v2
    [*] --> NewProject
    NewProject --> ImportSources
    ImportSources --> SchemaDetection
    SchemaDetection --> DefineDestinations
    DefineDestinations --> CreateStages
    CreateStages --> ConfigureChains
    ConfigureChains --> MapFields
    MapFields --> Validate
    Validate --> Test
    Test --> Review
    Review --> Execute
    Execute --> [*]
```

### Chain Configuration Flow

```mermaid
sequenceDiagram
    participant User
    participant Canvas
    participant Library
    participant Validator
    participant Preview
    
    User->>Canvas: Select source field
    User->>Library: Drag mapper
    Library->>Canvas: Add mapper node
    Canvas->>Validator: Check compatibility
    Validator->>Canvas: Update validation status
    User->>Canvas: Connect nodes
    Canvas->>Validator: Validate chain
    Validator->>Preview: Generate preview
    Preview->>User: Show transformation
```

## Error Handling Strategy

### Error Levels

1. **Critical Errors**
   - Stop execution immediately
   - Rollback transactions
   - Alert administrators

2. **Validation Errors**
   - Log error with row details
   - Continue processing in test mode
   - Highlight in UI

3. **Warnings**
   - Log for review
   - Continue processing
   - Display count in UI

### Error Display Hierarchy

```mermaid
graph TD
    subgraph "Error Display Layers"
        A[Canvas Level<br/>Red outline on nodes]
        B[Chain Level<br/>Warning icons]
        C[Stage Level<br/>Status indicators]
        D[Project Level<br/>Summary dashboard]
    end
    
    subgraph "Error Details Panel"
        E[Error Type]
        F[Affected Rows]
        G[Sample Data]
        H[Suggested Fixes]
        I[Add Mapper Option]
    end
    
    A --> E
    B --> E
    C --> E
    D --> E
```

## 8-Week Agile Development Plan

### Epic 1: Foundation & Core Architecture (Weeks 1-2)

#### Sprint 1 (Week 1-2)

**Story 1.1: Project Setup & Infrastructure**
- Task: Initialize TypeScript project with proper configuration
- Task: Setup ESLint, Prettier, and pre-commit hooks
- Task: Configure Jest for testing
- Task: Setup CI/CD pipeline (GitHub Actions)
- Task: Create project documentation structure
- Task: Setup development environment guidelines

**Story 1.2: Core Interfaces & Base Classes**
- Task: Define IDataSource, IMapper, IChain, IStage interfaces
- Task: Implement BaseMapper abstract class
- Task: Create validation result types
- Task: Setup error handling framework
- Task: Implement logging infrastructure
- Task: Write unit tests for base classes

**Story 1.3: JSON Schema Definition**
- Task: Create JSON schema for project configuration
- Task: Create JSON schema for stage configuration
- Task: Create JSON schema for chain configuration
- Task: Implement schema validation using AJV
- Task: Create TypeScript types from schemas
- Task: Write schema documentation
- Task: Create example configurations

### Epic 2: Data Sources & Destinations (Weeks 3-4)

#### Sprint 2 (Week 3-4)

**Story 2.1: Implement Data Sources**
- Task: Create XLSX reader with streaming support
- Task: Handle multiple sheets in XLSX files
- Task: Implement CSV reader with encoding detection
- Task: Add schema detection for sources
- Task: Implement destination table as source capability
- Task: Create data source factory pattern
- Task: Write comprehensive tests

**Story 2.2: Implement Destinations**
- Task: Create database destination connector
- Task: Implement ETL ID generation and management
- Task: Add transaction support for writes
- Task: Create rollback mechanism
- Task: Implement batch insert optimization
- Task: Add connection pooling
- Task: Performance test with 1M+ records

**Story 2.3: Data Streaming Pipeline**
- Task: Implement async iterator pattern
- Task: Add chunking and buffering logic
- Task: Create memory management utilities
- Task: Add progress tracking hooks
- Task: Implement pause/resume capability
- Task: Create backpressure handling
- Task: Add stream error recovery

### Epic 3: Mapper Library Implementation (Weeks 5-6)

#### Sprint 3 (Week 5-6)

**Story 3.1: String & Validation Mappers**
- Task: Implement all string transformation mappers
- Task: Create validation mapper suite
- Task: Add regex-based mappers
- Task: Implement email/phone/postcode validators
- Task: Create length and range validators
- Task: Add custom validation support
- Task: Write unit tests for each mapper

**Story 3.2: Type Conversion & Business Logic Mappers**
- Task: Implement type conversion mappers
- Task: Create date/time mappers with timezone support
- Task: Add calculation mappers
- Task: Implement currency conversion
- Task: Create conditional mappers
- Task: Add aggregation mappers
- Task: Create mapper documentation

**Story 3.3: API & External Integration Mappers**
- Task: Implement API hydrator with retry logic
- Task: Create rate limiting system
- Task: Add batch processing support
- Task: Implement caching layer
- Task: Create database lookup mapper
- Task: Add authentication handling
- Task: Create mock API for testing

**Story 3.4: ETL-Specific Mappers**
- Task: Implement ETL ID lookup mapper
- Task: Create cross-reference mapper
- Task: Add duplicate detection
- Task: Implement merge mapper
- Task: Create pivot transformation
- Task: Add data quality mappers

### Epic 4: Execution Engine & Orchestration (Week 7)

#### Sprint 4 (Week 7)

**Story 4.1: ETL Execution Engine**
- Task: Implement project-level execution
- Task: Create stage-based execution with dependencies
- Task: Add parallel chain processing within stages
- Task: Create execution modes (test/preview/live)
- Task: Implement error aggregation
- Task: Add execution state management
- Task: Create execution logging

**Story 4.2: Foreign Key Resolution**
- Task: Implement ETL ID tracking system
- Task: Create cross-reference resolution
- Task: Add dependency validation
- Task: Implement FK integrity checking
- Task: Create orphan record detection
- Task: Add circular reference detection
- Task: Write integration tests

**Story 4.3: Testing & Validation Framework**
- Task: Create test data generator
- Task: Implement preview mode with configurable limits
- Task: Add validation reporting system
- Task: Create performance benchmarks
- Task: Implement memory profiling
- Task: Add regression testing
- Task: Write end-to-end tests

### Epic 5: Visual Builder & UI (Week 8)

#### Sprint 5 (Week 8)

**Story 5.1: React Application Setup**
- Task: Setup React project with TypeScript
- Task: Configure build tools (Vite/Webpack)
- Task: Setup state management (Redux/Zustand)
- Task: Configure routing
- Task: Setup component library
- Task: Create theme system
- Task: Setup testing framework

**Story 5.2: Canvas Implementation**
- Task: Integrate React Flow library
- Task: Create custom node components
- Task: Implement drag-and-drop from library
- Task: Add connection validation
- Task: Create auto-layout algorithm
- Task: Implement zoom/pan controls
- Task: Add minimap navigation

**Story 5.3: Configuration UI**
- Task: Create mapper configuration panels
- Task: Implement source/destination selectors
- Task: Add real-time validation display
- Task: Create test data upload interface
- Task: Implement execution control panel
- Task: Add environment variable management
- Task: Create settings persistence

**Story 5.4: Visualization & Reporting**
- Task: Create execution progress display
- Task: Implement error highlighting system
- Task: Add data preview tables
- Task: Create execution reports
- Task: Implement export functionality
- Task: Add performance metrics display
- Task: Create audit trail viewer

### Epic 6: Testing, Documentation & Deployment (Ongoing)

**Story 6.1: Comprehensive Testing**
- Task: Create unit test suite (>80% coverage)
- Task: Implement integration tests
- Task: Add performance tests
- Task: Create load tests (1M+ records)
- Task: Implement E2E tests
- Task: Add chaos testing
- Task: Create test automation

**Story 6.2: Documentation**
- Task: Write API documentation
- Task: Create user guide
- Task: Write mapper development guide
- Task: Create video tutorials
- Task: Write troubleshooting guide
- Task: Create architecture documentation
- Task: Add inline code documentation

**Story 6.3: Deployment & DevOps**
- Task: Create Docker containers
- Task: Setup Kubernetes manifests
- Task: Configure monitoring (Prometheus/Grafana)
- Task: Setup logging (ELK stack)
- Task: Create backup strategies
- Task: Implement security scanning
- Task: Setup automated deployments

### Epic 7: AI Integration Planning (Future Phase)

**Research & Design Tasks:**
1. Define training data requirements
2. Design AI suggestion API
3. Create feedback collection mechanism
4. Plan incremental learning system
5. Design confidence scoring
6. Create A/B testing framework
7. Document AI integration points

## Performance Requirements

1. **Throughput**: Process 100,000 records per minute
2. **Memory**: Maximum 2GB RAM for 1M records
3. **Latency**: Sub-second response for UI interactions
4. **Scalability**: Support 30+ tables simultaneously
5. **Reliability**: 99.9% uptime for production runs
6. **Recovery**: Automatic retry with exponential backoff

## Security Considerations

1. **Data Protection**
   - Encryption at rest and in transit
   - PII data masking in logs
   - Secure credential storage

2. **Access Control**
   - Role-based permissions
   - Audit logging
   - API key management

3. **Compliance**
   - GDPR compliance
   - Data retention policies
   - Right to deletion support

## Success Metrics

1. **Performance**: Process 1M records in under 10 minutes
2. **Accuracy**: 99.9% data integrity validation
3. **Extensibility**: New mapper added in < 2 hours
4. **Usability**: Non-technical users can create mappings
5. **Reliability**: Zero data loss, full rollback capability
6. **Adoption**: 80% reduction in manual migration effort

## Technical Stack

- **Backend**: Node.js, TypeScript, Express
- **Frontend**: React, TypeScript, React Flow
- **Database**: PostgreSQL with transaction support
- **Queue**: Bull/Redis for job management
- **Testing**: Jest, React Testing Library
- **Documentation**: TypeDoc, Storybook
- **Monitoring**: Prometheus, Grafana
- **CI/CD**: GitHub Actions, Docker

## Conclusion

This ETL system provides a robust, extensible foundation for data migration with visual configuration capabilities. The modular architecture ensures easy maintenance and extension, while the comprehensive validation system ensures data integrity throughout the migration process. The staged execution model with proper dependency management allows for complex multi-table migrations while maintaining referential integrity through the ETL ID system.