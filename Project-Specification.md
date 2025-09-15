# Complete ETL System Specification

## Executive Summary

A modular, extensible ETL system built in Node.js/TypeScript that transforms data from spreadsheets (XLSX/CSV) into a structured booking system database. The system uses JSON-based configuration files to define transformation chains, supports visual representation of data flows, and includes comprehensive validation and error handling.

---

# Part 1: ETL Hierarchy Guide

## System Hierarchy Overview

The ETL system follows a three-level hierarchy that organizes data transformation work into manageable, sequential components:

```
📁 Project (Complete ETL Migration)
  └── 📂 Stage (Execution Phase)
      └── ⛓️ Chain (Field Mapping Pipeline)
          └── 🔧 Mappers (Transformation Steps)
```

## Hierarchy Definitions

### 🎯 Project
**The complete ETL migration initiative**
- Contains all configuration for an entire data migration
- Defines all data sources and destinations
- Orchestrates multiple stages in sequence
- Manages dependencies between stages
- Single point of execution for the entire migration

### 📊 Stage
**A logical grouping of related data transformations**
- Represents a phase of the migration (e.g., "Import Customers")
- Contains multiple chains that run together
- Can depend on other stages (executed sequentially)
- All chains within a stage process in parallel
- Provides transaction boundaries for rollback

### ⚡ Chain
**A single field-to-field transformation pipeline**
- Maps one source field to one destination field
- Contains a sequence of mappers
- Represents the data flow for a specific attribute
- Executes transformations in order
- Smallest unit of validation and testing

### 🔄 Mapper
**An individual transformation step**
- Performs a specific operation (validate, transform, convert)
- Can have multiple inputs and outputs
- Configurable for different behaviors
- Reusable across different chains

## Real-World Example: Concert Booking System Migration

### Complete Migration Flow

```mermaid
graph TB
    subgraph "PROJECT: Concert Booking Migration v2.0"
        subgraph "STAGE 1: Venue Import"
            V1[Chain: Venue Names]
            V2[Chain: Venue Addresses]
            V3[Chain: Venue Capacity]
            V4[Chain: Venue Contact Info]
        end
        
        subgraph "STAGE 2: Artist Import"
            A1[Chain: Artist Names]
            A2[Chain: Artist Genres]
            A3[Chain: Artist Fees]
            A4[Chain: Artist Contacts]
        end
        
        subgraph "STAGE 3: Customer Import"
            C1[Chain: Customer Names]
            C2[Chain: Customer Emails]
            C3[Chain: Customer Phones]
            C4[Chain: Customer Addresses]
            C5[Chain: Customer Preferences]
        end
        
        subgraph "STAGE 4: Event Import"
            E1[Chain: Event Details]
            E2[Chain: Event Dates]
            E3[Chain: Venue Links]
            E4[Chain: Artist Links]
            E5[Chain: Pricing Tiers]
        end
        
        subgraph "STAGE 5: Order Import"
            O1[Chain: Order Headers]
            O2[Chain: Customer Links]
            O3[Chain: Order Items]
            O4[Chain: Payment Info]
        end
        
        subgraph "STAGE 6: Ticket Import"
            T1[Chain: Ticket Generation]
            T2[Chain: Seat Assignment]
            T3[Chain: QR Codes]
        end
    end
    
    Stage1 --> Stage2
    Stage2 --> Stage3
    Stage3 --> Stage4
    Stage4 --> Stage5
    Stage5 --> Stage6
```

### Stage Dependencies and Execution Order

```mermaid
graph TD
    subgraph "Execution Timeline"
        Start([Start Migration])
        
        Stage1[Stage 1: Venues<br/>No Dependencies<br/>✅ Can run immediately]
        Stage2[Stage 2: Artists<br/>No Dependencies<br/>✅ Can run immediately]
        Stage3[Stage 3: Customers<br/>No Dependencies<br/>✅ Can run immediately]
        
        Stage4[Stage 4: Events<br/>Depends on: Venues, Artists<br/>⏸️ Waits for Stage 1 & 2]
        
        Stage5[Stage 5: Orders<br/>Depends on: Customers, Events<br/>⏸️ Waits for Stage 3 & 4]
        
        Stage6[Stage 6: Tickets<br/>Depends on: Orders<br/>⏸️ Waits for Stage 5]
        
        End([Migration Complete])
        
        Start --> Stage1
        Start --> Stage2
        Start --> Stage3
        
        Stage1 --> Stage4
        Stage2 --> Stage4
        Stage3 --> Stage5
        Stage4 --> Stage5
        
        Stage5 --> Stage6
        Stage6 --> End
    end
```

### Detailed Chain Example: Customer Email Processing

```mermaid
graph LR
    subgraph "Source Data"
        S[customers.csv<br/>EMAIL_ADDRESS]
    end
    
    subgraph "Chain: Customer Email Processing"
        subgraph "Mapper 1"
            M1[Trim Whitespace]
        end
        
        subgraph "Mapper 2"
            M2[Lowercase]
        end
        
        subgraph "Mapper 3"
            M3[Email Validator]
        end
        
        subgraph "Mapper 4"
            M4[Duplicate Checker]
        end
    end
    
    subgraph "Destination"
        D[customers.email]
    end
    
    S --> M1
    M1 --> M2
    M2 --> M3
    M3 --> M4
    M4 --> D
```

### ETL ID Resolution Across Stages

```mermaid
graph TD
    subgraph "Stage 3: Customers"
        C1[Import Customer<br/>Source ID: 'CUST_001'<br/>Generated ID: 12345<br/>ETL_ID: 'CUST_001']
    end
    
    subgraph "Stage 5: Orders"
        O1[Import Order<br/>Customer Ref: 'CUST_001']
        O2[ETL ID Lookup Mapper<br/>Find customer where ETL_ID = 'CUST_001']
        O3[Order Record<br/>customer_id: 12345]
    end
    
    C1 -.->|Stored in customers table| O2
    O1 --> O2
    O2 --> O3
```

---

# Part 2: System Architecture

## Core Interfaces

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

// Special interface for Aggregator Mapper
interface IAggregatorMapper extends IMapper {
  aggregationType: 'max' | 'min' | 'count' | 'sum' | 'avg' | 'first' | 'last' | 'filter' | 'unique';
  scope: 'full_dataset' | 'conditional' | 'grouped';
  condition?: AggregatorCondition;
  groupBy?: string;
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
            "id": "customer_id_generator",
            "name": "Generate Customer IDs",
            "sourceId": "customers_xlsx",
            "destinationId": "customers_table",
            "mappers": [
              {
                "type": "aggregator",
                "config": {
                  "aggregationType": "max",
                  "scope": "full_dataset",
                  "targetTable": "customers_table",
                  "targetField": "id",
                  "outputField": "maxId"
                }
              },
              {
                "type": "sequenceGenerator",
                "config": {
                  "startFrom": "${maxId} + 1"
                }
              }
            ],
            "destinationField": "id"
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
            "id": "high_value_order_flag",
            "name": "Flag High Value Orders",
            "sourceId": "orders_csv",
            "destinationId": "orders_table",
            "sourceField": "amount",
            "mappers": [
              {
                "type": "aggregator",
                "config": {
                  "aggregationType": "avg",
                  "scope": "full_dataset",
                  "targetTable": "orders_csv",
                  "targetField": "amount",
                  "outputField": "avgOrderValue"
                }
              },
              {
                "type": "conditional",
                "config": {
                  "condition": "amount > ${avgOrderValue} * 2",
                  "trueValue": "HIGH_VALUE",
                  "falseValue": "STANDARD"
                }
              }
            ],
            "destinationField": "order_tier"
          }
        ]
      }
    ]
  }
}
```

---

# Part 3: Mapper Library

## Complete Mapper Categories

### 1. String Transformation Mappers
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

### 2. Validation Mappers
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

### 3. Type Conversion Mappers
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

### 4. Data Enhancement Mappers
- **APIHydrator**: Fetch data from external API
- **DatabaseLookup**: Query database for data
- **GeocodingMapper**: Convert address to coordinates
- **AddressNormalizer**: Standardize addresses
- **HashGenerator**: Generate hashes (MD5, SHA)
- **UUIDGenerator**: Generate unique IDs
- **SequenceGenerator**: Generate sequential IDs
- **RandomGenerator**: Generate random values

### 5. Business Logic Mappers
- **PriceCalculator**: Calculate prices with tax
- **TaxCalculator**: Calculate tax amounts
- **CurrencyConverter**: Convert between currencies
- **AgeCalculator**: Calculate age from DOB
- **DateDifferenceCalculator**: Days between dates
- **BusinessDaysCalculator**: Working days calculation
- **DiscountCalculator**: Apply discount rules
- **RoundingMapper**: Round numbers

### 6. Conditional Mappers
- **ConditionalMapper**: If-then-else logic
- **SwitchMapper**: Multiple condition branching
- **DefaultValueMapper**: Set default if null
- **CoalesceMapper**: First non-null value
- **NullIfMapper**: Set null on condition
- **FilterMapper**: Filter based on condition

### 7. ETL-Specific Mappers
- **ETLIdLookup**: Resolve foreign keys via ETL IDs
- **CrossReferenceMapper**: Link between tables
- **DuplicateDetector**: Find duplicate records
- **MergeMapper**: Merge multiple sources
- **PivotMapper**: Pivot table transformation

### 8. Aggregator Mapper (Dataset Operations)

The **Aggregator Mapper** is a special mapper that operates on entire datasets rather than individual records. It enables calculations and operations across all records in a data source.

#### Aggregator Mapper Capabilities

```typescript
class AggregatorMapper extends BaseMapper {
  config: {
    aggregationType: 'max' | 'min' | 'count' | 'sum' | 'avg' | 
                    'first' | 'last' | 'filter' | 'unique' | 
                    'percentile' | 'stddev' | 'variance';
    scope: 'full_dataset' | 'conditional' | 'grouped';
    targetTable: string;  // Source table to aggregate from
    targetField: string;  // Field to aggregate
    condition?: {         // Optional filtering
      field: string;
      operator: '=' | '!=' | '>' | '<' | '>=' | '<=' | 'in' | 'like';
      value: any;
    };
    groupBy?: string;     // For grouped aggregations
    outputField: string;  // Name for the result
  }
}
```

#### Aggregator Mapper Use Cases

1. **Finding Maximum/Minimum Values**
```json
{
  "type": "aggregator",
  "config": {
    "aggregationType": "max",
    "scope": "full_dataset",
    "targetTable": "customers",
    "targetField": "customer_id",
    "outputField": "maxCustomerId"
  }
}
```

2. **Counting Records with Conditions**
```json
{
  "type": "aggregator",
  "config": {
    "aggregationType": "count",
    "scope": "conditional",
    "targetTable": "orders",
    "condition": {
      "field": "status",
      "operator": "=",
      "value": "completed"
    },
    "outputField": "completedOrderCount"
  }
}
```

3. **Calculating Averages for Grouped Data**
```json
{
  "type": "aggregator",
  "config": {
    "aggregationType": "avg",
    "scope": "grouped",
    "targetTable": "orders",
    "targetField": "amount",
    "groupBy": "customer_id",
    "outputField": "avgOrderValuePerCustomer"
  }
}
```

4. **Finding Unique Values**
```json
{
  "type": "aggregator",
  "config": {
    "aggregationType": "unique",
    "scope": "full_dataset",
    "targetTable": "customers",
    "targetField": "email_domain",
    "outputField": "uniqueDomains"
  }
}
```

5. **Filtering Records**
```json
{
  "type": "aggregator",
  "config": {
    "aggregationType": "filter",
    "scope": "conditional",
    "targetTable": "products",
    "condition": {
      "field": "price",
      "operator": ">",
      "value": 100
    },
    "outputField": "premiumProducts"
  }
}
```

#### Aggregator Mapper in Chain Context

```mermaid
graph LR
    subgraph "Aggregator Example: Auto-increment ID Generation"
        S1[Source Data]
        A1[Aggregator<br/>Find Max ID]
        M1[Sequence Generator<br/>Start from Max+1]
        D1[Destination<br/>New ID]
        
        S1 --> A1
        A1 -->|maxId: 1000| M1
        M1 -->|1001, 1002...| D1
    end
```

---

# Part 4: Visual Builder Architecture

## Component Overview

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

## UI Component Descriptions

### 1. Project Explorer (Left Sidebar)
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

### 2. Stage Manager (Top Panel)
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

### 3. Chain Canvas (Main Area)

**Visual Flow Example**
```mermaid
graph LR
    subgraph "Source Data"
        S1[customers.xlsx<br/>fullName]
        S2[customers.xlsx<br/>email]
        S3[ALL RECORDS]
    end
    
    subgraph "Mappers"
        M1[Splitter<br/>delimiter: ' ']
        M2[TitleCase]
        M3[TitleCase]
        M4[Lowercase]
        M5[Email Validator]
        A1[Aggregator<br/>Find Max ID]
        M6[ID Generator]
    end
    
    subgraph "Destination"
        D1[customers.forename]
        D2[customers.surname]
        D3[customers.email_address]
        D4[customers.id]
    end
    
    S1 --> M1
    M1 -->|firstName| M2
    M1 -->|lastName| M3
    M2 --> D1
    M3 --> D2
    S2 --> M4
    M4 --> M5
    M5 --> D3
    S3 --> A1
    A1 --> M6
    M6 --> D4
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

### 4. Mapper Library (Right Sidebar)
**Organization**
- Categorized mapper list (including Aggregator category)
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

### 5. Configuration Panel (Bottom Panel)
**Node Configuration**
- Context-sensitive settings
- Live validation
- Environment variable integration
- Test with sample data
- Configuration templates

**Aggregator-Specific Configuration**
- Aggregation type selector
- Scope definition (full/conditional/grouped)
- Condition builder interface
- Group-by field selector
- Output field naming

### 6. Test Runner (Modal/Overlay)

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
    H --> L[Aggregation Results]
```

### 7. Execution Monitor (Status Bar/Dashboard)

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
        I[Aggregations: 5 complete]
    end
```

---

# Part 5: Execution Engine

## Processing Flow with Aggregator Support

```typescript
class ETLExecutionEngine {
  private aggregatorCache: Map<string, any> = new Map();
  
  async executeStage(stage: IStage, mode: ExecutionMode): Promise<StageResult> {
    // First pass: Execute all aggregator mappers
    for (const chain of stage.chains) {
      for (const mapper of chain.mappers) {
        if (mapper.type === 'aggregator') {
          const result = await this.executeAggregator(mapper);
          this.aggregatorCache.set(mapper.config.outputField, result);
        }
      }
    }
    
    // Second pass: Execute all chains with aggregator results available
    const chainResults = await Promise.all(
      stage.chains.map(chain => this.executeChain(chain, mode))
    );
    
    return {
      stageId: stage.id,
      success: chainResults.every(r => r.success),
      chainResults
    };
  }
  
  async executeAggregator(mapper: IAggregatorMapper): Promise<any> {
    const source = this.getDataSource(mapper.config.targetTable);
    
    switch (mapper.config.aggregationType) {
      case 'max':
        return await this.findMax(source, mapper.config);
      case 'count':
        return await this.countRecords(source, mapper.config);
      case 'filter':
        return await this.filterRecords(source, mapper.config);
      case 'unique':
        return await this.findUnique(source, mapper.config);
      // ... other aggregation types
    }
  }
}
```

---

# Part 6: 8-Week Agile Development Plan

## Epic 1: Foundation & Core Architecture (Weeks 1-2)

### Sprint 1 (Week 1-2)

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
- Task: Create IAggregatorMapper interface
- Task: Create validation result types
- Task: Setup error handling framework
- Task: Implement logging infrastructure
- Task: Write unit tests for base classes

**Story 1.3: JSON Schema Definition**
- Task: Create JSON schema for project configuration
- Task: Create JSON schema for stage configuration
- Task: Create JSON schema for chain configuration
- Task: Add aggregator mapper schema
- Task: Implement schema validation using AJV
- Task: Create TypeScript types from schemas
- Task: Write schema documentation

## Epic 2: Data Sources & Destinations (Weeks 3-4)

### Sprint 2 (Week 3-4)

**Story 2.1: Implement Data Sources**
- Task: Create XLSX reader with streaming support
- Task: Handle multiple sheets in XLSX files
- Task: Implement CSV reader with encoding detection
- Task: Add schema detection for sources
- Task: Implement destination table as source capability
- Task: Create data source factory pattern
- Task: Add dataset access for aggregator mapper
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
- Task: Implement aggregator data collection

## Epic 3: Mapper Library Implementation (Weeks 5-6)

### Sprint 3 (Week 5-6)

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
- Task: Create mapper documentation

**Story 3.3: Aggregator Mapper Implementation**
- Task: Implement max/min aggregation
- Task: Create count with conditions
- Task: Add sum/average calculations
- Task: Implement grouped aggregations
- Task: Create unique value finder
- Task: Add percentile calculations
- Task: Implement filter operations
- Task: Create caching mechanism for results
- Task: Add performance optimizations
- Task: Write comprehensive tests

**Story 3.4: API & External Integration Mappers**
- Task: Implement API hydrator with retry logic
- Task: Create rate limiting system
- Task: Add batch processing support
- Task: Implement caching layer
- Task: Create database lookup mapper
- Task: Add authentication handling
- Task: Create mock API for testing

**Story 3.5: ETL-Specific Mappers**
- Task: Implement ETL ID lookup mapper
- Task: Create cross-reference mapper
- Task: Add duplicate detection
- Task: Implement merge mapper
- Task: Create pivot transformation
- Task: Add data quality mappers

## Epic 4: Execution Engine & Orchestration (Week 7)

### Sprint 4 (Week 7)

**Story 4.1: ETL Execution Engine**
- Task: Implement project-level execution
- Task: Create stage-based execution with dependencies
- Task: Add parallel chain processing within stages
- Task: Implement aggregator pre-processing phase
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
- Task: Test aggregator with large datasets
- Task: Implement memory profiling
- Task: Add regression testing
- Task: Write end-to-end tests

## Epic 5: Visual Builder & UI (Week 8)

### Sprint 5 (Week 8)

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
- Task: Add aggregator node type
- Task: Implement drag-and-drop from library
- Task: Add connection validation
- Task: Create auto-layout algorithm
- Task: Implement zoom/pan controls
- Task: Add minimap navigation

**Story 5.3: Configuration UI**
- Task: Create mapper configuration panels
- Task: Add aggregator configuration UI
- Task: Implement source/destination selectors
- Task: Add real-time validation display
- Task: Create test data upload interface
- Task: Implement execution control panel
- Task: Add environment variable management
- Task: Create settings persistence

**Story 5.4: Visualization & Reporting**
- Task: Create execution progress display
- Task: Add aggregation results viewer
- Task: Implement error highlighting system
- Task: Add data preview tables
- Task: Create execution reports
- Task: Implement export functionality
- Task: Add performance metrics display
- Task: Create audit trail viewer

## Epic 6: Testing, Documentation & Deployment (Ongoing)

**Story 6.1: Comprehensive Testing**
- Task: Create unit test suite (>80% coverage)
- Task: Test aggregator with various data sizes
- Task: Implement integration tests
- Task: Add performance tests
- Task: Create load tests (1M+ records)
- Task: Implement E2E tests
- Task: Add chaos testing
- Task: Create test automation

**Story 6.2: Documentation**
- Task: Write API documentation
- Task: Document aggregator mapper usage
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

---

# Part 7: Testing Strategy

## Testing Hierarchy

```mermaid
graph TD
    subgraph "Testing Levels"
        PT[Project Test<br/>Run entire migration with sample data]
        ST[Stage Test<br/>Run single stage in isolation]
        CT[Chain Test<br/>Test individual field mapping]
        MT[Mapper Test<br/>Unit test single transformation]
        AT[Aggregator Test<br/>Test dataset operations]
    end
    
    PT --> ST
    ST --> CT
    CT --> MT
    CT --> AT
```

## Aggregator Mapper Testing

```typescript
describe('Aggregator Mapper Tests', () => {
  test('should find maximum ID in dataset', async () => {
    const mapper = new AggregatorMapper({
      aggregationType: 'max',
      scope: 'full_dataset',
      targetTable: 'customers',
      targetField: 'id',
      outputField: 'maxId'
    });
    
    const result = await mapper.execute(testDataset);
    expect(result.maxId).toBe(9999);
  });
  
  test('should count records with condition', async () => {
    const mapper = new AggregatorMapper({
      aggregationType: 'count',
      scope: 'conditional',
      targetTable: 'orders',
      condition: {
        field: 'status',
        operator: '=',
        value: 'completed'
      },
      outputField: 'completedCount'
    });
    
    const result = await mapper.execute(testDataset);
    expect(result.completedCount).toBe(750);
  });
  
  test('should handle grouped aggregations', async () => {
    const mapper = new AggregatorMapper({
      aggregationType: 'avg',
      scope: 'grouped',
      targetTable: 'orders',
      targetField: 'amount',
      groupBy: 'customer_id',
      outputField: 'avgByCustomer'
    });
    
    const result = await mapper.execute(testDataset);
    expect(result.avgByCustomer).toHaveProperty('CUST_001');
    expect(result.avgByCustomer['CUST_001']).toBeCloseTo(125.50);
  });
});
```

---

# Part 8: Performance Requirements

1. **Throughput**: Process 100,000 records per minute
2. **Memory**: Maximum 2GB RAM for 1M records
3. **Latency**: Sub-second response for UI interactions
4. **Scalability**: Support 30+ tables simultaneously
5. **Aggregations**: Complete dataset scans in < 5 seconds for 1M records
6. **Reliability**: 99.9% uptime for production runs
7. **Recovery**: Automatic retry with exponential backoff

---

# Part 9: Security Considerations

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

---

# Part 10: Success Metrics

1. **Performance**: Process 1M records in under 10 minutes
2. **Accuracy**: 99.9% data integrity validation
3. **Extensibility**: New mapper added in < 2 hours
4. **Usability**: Non-technical users can create mappings
5. **Reliability**: Zero data loss, full rollback capability
6. **Adoption**: 80% reduction in manual migration effort
7. **Aggregations**: Support complex dataset operations without memory overflow

---

# Part 11: Technical Stack

- **Backend**: Node.js, TypeScript, Express
- **Frontend**: React, TypeScript, React Flow
- **Database**: PostgreSQL with transaction support
- **Queue**: Bull/Redis for job management
- **Testing**: Jest, React Testing Library
- **Documentation**: TypeDoc, Storybook
- **Monitoring**: Prometheus, Grafana
- **CI/CD**: GitHub Actions, Docker

---

# Part 12: Common Patterns

## Pattern 1: Master Data First
```
Stage 1: Reference Data (Countries, Currencies)
Stage 2: Master Data (Customers, Products)
Stage 3: Transactional Data (Orders, Payments)
Stage 4: Derived Data (Reports, Analytics)
```

## Pattern 2: Incremental Validation
```
Stage 1: Import Raw Data
Stage 2: Validate and Clean
Stage 3: Transform and Enrich
Stage 4: Final Integration
```

## Pattern 3: Multi-Source Integration
```
Stage 1: Source A - Customers
Stage 2: Source B - Customers
Stage 3: Merge and Deduplicate
Stage 4: Final Customer Table
```

## Pattern 4: Aggregation-Based ID Generation
```
Stage 1: Find Max Existing ID (Aggregator)
Stage 2: Generate New Sequential IDs
Stage 3: Import with New IDs
```

---

# Conclusion

This ETL system provides a robust, extensible foundation for data migration with visual configuration capabilities. The hierarchical Project → Stage → Chain → Mapper structure ensures:

- **Organization**: Logical grouping of related work
- **Control**: Dependency management and execution order
- **Performance**: Parallel processing within stages
- **Reliability**: Transaction boundaries and rollback points
- **Flexibility**: Support for complex operations via Aggregator Mapper
- **Maintainability**: Clear structure for complex migrations

The addition of the Aggregator Mapper enables sophisticated dataset operations including finding maximum values for ID generation, conditional counting, filtering, and grouped calculations - all essential for complex ETL scenarios where decisions need to be made based on the entire dataset rather than individual records.