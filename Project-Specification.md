# Complete ETL System Specification

## Executive Summary

A modular, extensible ETL system built in Node.js/TypeScript that transforms data from spreadsheets (XLSX/CSV) into a structured booking system database. The system uses JSON-based configuration files to define transformation chains, supports visual representation of data flows, and includes comprehensive validation and error handling.

<img width="874" height="669" alt="image" src="https://github.com/user-attachments/assets/f8b04c07-4f64-46f4-b30f-03577d02cba4" />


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

### 7. Filter Mappers
- **DateFilterMapper**: Filter records by date ranges
- **NumericFilterMapper**: Filter by numeric conditions
- **StringFilterMapper**: Filter by string patterns
- **BooleanFilterMapper**: Filter by boolean conditions
- **RegexFilterMapper**: Filter using regex patterns
- **ComparisonFilterMapper**: Complex comparison filters
- **RangeFilterMapper**: Filter within min/max ranges
- **ListFilterMapper**: Filter by inclusion/exclusion lists
- **NullFilterMapper**: Filter null/non-null values
- **CustomFilterMapper**: User-defined filter logic

### 7. ETL-Specific Mappers
- **ETLIdLookup**: Resolve foreign keys via ETL IDs
- **CrossReferenceMapper**: Link between tables
- **DuplicateDetector**: Find duplicate records
- **MergeMapper**: Merge multiple sources
- **PivotMapper**: Pivot table transformation

### 8. Filter Mappers (Record Selection)

Filter Mappers act as gates in the transformation chain, allowing only records that meet specific criteria to continue through the pipeline. Records that don't match are excluded from further processing.

#### Filter Mapper Types and Examples

```typescript
interface IFilterMapper extends IMapper {
  filterType: 'date' | 'numeric' | 'string' | 'boolean' | 'regex' | 'custom';
  condition: FilterCondition;
  action: 'include' | 'exclude';  // Include matching or exclude matching
  onFilteredOut?: 'skip' | 'error' | 'default';  // What to do with filtered records
}
```

**Date Filter Example**
```json
{
  "type": "dateFilter",
  "config": {
    "field": "createdAt",
    "operator": "after",
    "value": "2024-01-01",
    "timezone": "UTC",
    "onFilteredOut": "skip"
  }
}
```

**Numeric Range Filter**
```json
{
  "type": "numericFilter",
  "config": {
    "field": "amount",
    "operator": "between",
    "min": 100,
    "max": 10000,
    "inclusive": true,
    "onFilteredOut": "skip"
  }
}
```

**String Pattern Filter**
```json
{
  "type": "stringFilter",
  "config": {
    "field": "email",
    "operator": "endsWith",
    "value": "@company.com",
    "caseSensitive": false,
    "onFilteredOut": "skip"
  }
}
```

**Complex Filter Chain Example**
```json
{
  "id": "premium_customer_filter_chain",
  "name": "Import Premium Customers Only",
  "sourceId": "customers_csv",
  "destinationId": "premium_customers_table",
  "mappers": [
    {
      "type": "dateFilter",
      "config": {
        "field": "joinedDate",
        "operator": "after",
        "value": "2020-01-01",
        "onFilteredOut": "skip"
      }
    },
    {
      "type": "numericFilter",
      "config": {
        "field": "totalSpent",
        "operator": ">=",
        "value": 1000,
        "onFilteredOut": "skip"
      }
    },
    {
      "type": "booleanFilter",
      "config": {
        "field": "isVerified",
        "value": true,
        "onFilteredOut": "skip"
      }
    },
    {
      "type": "emailValidator"
    },
    {
      "type": "apiHydrator",
      "config": {
        "endpoint": "/api/customer/premium-status",
        "method": "GET"
      }
    }
  ]
}
```

### 9. Aggregator Mapper (Dataset Operations)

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

## Development Philosophy
Each phase delivers a complete, usable product that solves real problems. Rather than building horizontally (all features partially), we build vertically (complete features that work end-to-end).

## Phase 1: Data Validation System (Weeks 1-2)
**Goal**: Deliver a CLI-based validation tool that compares source data against existing destination data, helping users identify gaps and data quality issues before migration.

### Week 1: Core Validation Engine
**Sprint 1 - Validation Foundation**

**Epic: Build Validation-Only System**

**Story 1.1: Project Setup & Core Validation Framework**
- Task: Initialize TypeScript project with validation focus
- Task: Setup commander.js for CLI interface
- Task: Create validation result data structures
- Task: Implement CSV/XLSX reader for source data
- Task: Create database connector for destination inspection
- Task: Design validation rule engine
- Task: Setup Jest testing framework

**Story 1.2: Comparison Engine**
- Task: Build record matching algorithms
- Task: Implement fuzzy matching for names/emails
- Task: Create missing record detection
- Task: Build duplicate detection in destination
- Task: Implement data type mismatch detection
- Task: Create field completeness checker
- Task: Add null value analysis

**Story 1.3: Basic Validators**
- Task: Email format validation
- Task: Phone number validation
- Task: Required field validation
- Task: Data type validation
- Task: Range/boundary validation
- Task: Pattern matching validation
- Task: Date format validation

### Week 2: Validation Reporting & Rules
**Sprint 2 - Actionable Validation Results**

**Story 2.1: Validation Report Generator**
- Task: Create detailed console output formatter
- Task: Build CSV report generation for issues
- Task: Generate missing records list
- Task: Create data quality scorecard
- Task: Build exception reports
- Task: Implement JSON report format
- Task: Add summary statistics

**Story 2.2: Custom Validation Rules**
- Task: Create rule definition JSON schema
- Task: Build business rule validator
- Task: Implement cross-field validation
- Task: Add conditional validation logic
- Task: Create validation rule templates
- Task: Build rule testing framework
- Task: Add regex-based validators

**Story 2.3: CLI Tool Polish**
- Task: Create comprehensive CLI commands
- Task: Add batch validation mode
- Task: Implement progress bars and spinners
- Task: Add validation-only configuration
- Task: Create verbose/quiet modes
- Task: Build help documentation
- Task: Add configuration file support

**Deliverable**: Production-ready CLI validation tool that can audit existing data and identify what needs to be migrated.

```bash
# Example CLI usage
etl validate --source customers.csv --destination postgres://db --table customers
etl validate --config validation-config.json --output report.csv
```

**Success Metrics**:
- Can validate 1M records in < 5 minutes
- Generates actionable CLI and file reports
- 95% accuracy in identifying missing records
- Zero false positives for required validations

---

## Phase 2: Code-First ETL Engine (Weeks 3-5)
**Goal**: Deliver a fully functional, JSON-configured ETL engine that can run complete migrations via CLI, focusing on the most commonly used mappers.

### Week 3: ETL Core Engine
**Sprint 3 - Transformation Foundation**

**Story 3.1: ETL Engine Architecture**
- Task: Extend validation engine to support transformations
- Task: Implement Project → Stage → Chain → Mapper hierarchy
- Task: Create execution engine with modes (test/preview/live)
- Task: Build transaction management
- Task: Implement rollback capability
- Task: Create execution state management
- Task: Add checkpoint system

**Story 3.2: Data Source & Destination Implementation**
- Task: Implement streaming data sources
- Task: Create destination writers with ETL ID
- Task: Build connection pooling
- Task: Implement batch processing (1000 records/batch)
- Task: Create resume capability from checkpoints
- Task: Add parallel chain processing
- Task: Implement memory management

**Story 3.3: Essential Mapper Library**
- Task: Implement string mappers (uppercase, lowercase, trim, titlecase)
- Task: Create splitter and concatenate mappers
- Task: Build type conversion mappers (string↔number, string↔date)
- Task: Integrate validation mappers from Phase 1
- Task: Create date formatter mapper
- Task: Implement replace mapper
- Task: Build default value mapper

### Week 4: Advanced Mappers & Orchestration
**Sprint 4 - Complex Transformations**

**Story 4.1: Critical Business Mappers**
- Task: Implement date filter mapper
- Task: Build numeric filter mapper
- Task: Create aggregator mapper (max, min, count, sum, avg)
- Task: Implement ETL ID lookup mapper
- Task: Build conditional mapper (if-then-else)
- Task: Create regex replace mapper
- Task: Implement duplicate detector

**Story 4.2: Stage Orchestration**
- Task: Implement stage dependency resolution
- Task: Build parallel chain execution within stages
- Task: Create foreign key resolution via ETL IDs
- Task: Implement stage-level transactions
- Task: Build error aggregation and reporting
- Task: Add execution progress tracking
- Task: Create stage rollback mechanism

**Story 4.3: Configuration & CLI**
- Task: Create comprehensive JSON schema
- Task: Build configuration validator
- Task: Implement dry-run mode
- Task: Create CLI execute command
- Task: Build progress reporting
- Task: Add execution logging
- Task: Create configuration templates

### Week 5: Production Hardening
**Sprint 5 - Production Readiness**

**Story 5.1: Performance Optimization**
- Task: Implement streaming optimizations
- Task: Add result caching for aggregators
- Task: Optimize mapper execution pipeline
- Task: Implement connection pooling
- Task: Add memory usage monitoring
- Task: Create performance profiling mode
- Task: Optimize large dataset handling

**Story 5.2: Error Handling & Recovery**
- Task: Build comprehensive error handling
- Task: Implement retry mechanisms (3 retries with exponential backoff)
- Task: Create detailed error reporting with row numbers
- Task: Build checkpoint/resume system
- Task: Add partial success handling
- Task: Implement detailed logging
- Task: Create error recovery strategies

**Story 5.3: CLI Enhancement**
- Task: Create feature-rich CLI with subcommands
- Task: Build configuration generator command
- Task: Add migration template library
- Task: Create debugging commands
- Task: Implement verbose logging options
- Task: Build execution history tracking
- Task: Add configuration validation command

**Deliverable**: Production-ready ETL engine usable via JSON configuration and CLI.

```bash
# Example CLI usage
etl run --config migration.json --mode test
etl run --config migration.json --mode live --checkpoint enabled
etl generate-config --source data.csv --destination postgres://db
etl validate-config --config migration.json
```

**Success Metrics**:
- Process 1M records in < 10 minutes
- Support 25+ essential mapper types
- Handle complex multi-stage migrations
- 99.9% data integrity
- Full checkpoint/resume capability

---

## Phase 3: Visual Configuration UI (Weeks 6-8)
**Goal**: Deliver an intuitive drag-and-drop interface that allows users to visually create configurations that can be exported to JSON and imported from existing JSON configurations.

### Week 6: UI Foundation
**Sprint 6 - Canvas Core**

**Story 6.1: React Application Setup**
- Task: Initialize React/TypeScript project with Vite
- Task: Setup integration with Phase 2 engine
- Task: Configure Redux/Zustand for state management
- Task: Create project structure
- Task: Setup build pipeline
- Task: Configure testing environment
- Task: Create component library structure

**Story 6.2: Canvas Implementation**
- Task: Integrate React Flow library
- Task: Create source panel component
- Task: Create destination panel component
- Task: Build mapper node components
- Task: Implement drag-and-drop from mapper library
- Task: Create connection validation system
- Task: Add canvas controls (zoom/pan/fit)

**Story 6.3: Configuration Management**
- Task: Create mapper library panel
- Task: Build mapper configuration forms
- Task: Implement JSON import functionality
- Task: Create JSON export functionality
- Task: Add project/stage/chain managers
- Task: Build save/load to localStorage
- Task: Create configuration validation UI

### Week 7: Advanced UI Features
**Sprint 7 - Interactive Features**

**Story 7.1: Visual Feedback Systems**
- Task: Implement real-time validation indicators
- Task: Create execution visualization
- Task: Build progress bars and status indicators
- Task: Add error highlighting on nodes
- Task: Create data flow animation
- Task: Implement connection type checking
- Task: Add validation result popups

**Story 7.2: Advanced Canvas Features**
- Task: Build auto-layout algorithm
- Task: Create minimap navigation
- Task: Implement multi-select operations
- Task: Add copy/paste for chains
- Task: Create undo/redo system (Ctrl+Z/Ctrl+Y)
- Task: Build search/filter for nodes
- Task: Implement keyboard shortcuts

**Story 7.3: Testing & Preview Integration**
- Task: Create test runner UI connected to CLI
- Task: Build data preview panels
- Task: Implement sample size selector
- Task: Create before/after diff visualization
- Task: Build validation results display
- Task: Add execution log viewer
- Task: Create error detail panels

### Week 8: Polish & Integration
**Sprint 8 - Production UI**

**Story 8.1: Import/Export Excellence**
- Task: Perfect JSON import from Phase 2 configs
- Task: Ensure exported JSON runs identically in CLI
- Task: Create configuration template library
- Task: Build config version management
- Task: Add configuration validation before export
- Task: Create backup/restore functionality
- Task: Implement config sharing via URL

**Story 8.2: User Experience Polish**
- Task: Implement comprehensive keyboard shortcuts
- Task: Add tooltips for all controls
- Task: Create interactive onboarding tutorial
- Task: Build contextual help system
- Task: Add accessibility features (ARIA labels)
- Task: Implement dark/light theme
- Task: Create responsive design for tablets

**Story 8.3: Production Deployment**
- Task: Create production build configuration
- Task: Setup Docker container
- Task: Configure environment variables
- Task: Create user documentation
- Task: Build configuration examples
- Task: Implement error tracking
- Task: Setup performance monitoring

**Deliverable**: Complete visual ETL configuration system that seamlessly works with Phase 2's JSON/CLI system.

```javascript
// Example of import/export compatibility
const config = await importFromJSON('phase2-config.json');
// Visual editing in UI...
const updatedConfig = canvas.exportToJSON();
// updatedConfig runs identically in Phase 2 CLI
```

**Success Metrics**:
- Users can create configurations visually in < 30 minutes
- 100% compatibility with Phase 2 JSON format
- Visual configurations execute identically to CLI
- Support for all Phase 2 mapper types
- < 100ms response time for all UI operations

---

## Continuous Throughout All Phases

### Testing Strategy
- **Phase 1**: 80% test coverage for validation logic
- **Phase 2**: 90% test coverage for transformation engine
- **Phase 3**: Component tests + E2E tests for critical workflows

### Documentation Milestones
- **Phase 1**: CLI documentation and validation rule guide
- **Phase 2**: Configuration schema documentation and mapper reference
- **Phase 3**: User guide with screenshots and video tutorials

### Quality Gates
Each sprint must pass before proceeding:
- All tests passing (unit, integration)
- Documentation updated
- Code review completed
- Performance benchmarks met
- CLI help text updated (Phases 1-2)
- UI responsive on 1080p screens (Phase 3)

### Performance Benchmarks
- **Phase 1**: Validate 200k records/minute
- **Phase 2**: Transform 100k records/minute
- **Phase 3**: Canvas handles 500+ nodes smoothly

---

## Future Phase: AI Integration (Week 9+)
**Goal**: Add AI-powered configuration generation and optimization

### Potential Features
- Analyze source/destination and auto-generate configurations
- Suggest optimal mapper chains based on data patterns
- Detect anomalies and data quality issues
- Auto-optimize stage dependencies
- Generate transformation rules from examples
- Natural language to configuration conversion

### Implementation Approach
- Integrate with Claude/GPT-4 APIs
- Build prompt engineering system
- Create feedback loop for improvements
- Implement confidence scoring
- Add human-in-the-loop validation

---

## Risk Mitigation

### Technical Risks
- **Risk**: Performance issues with large datasets
- **Mitigation**: Implement streaming and chunking in Phase 2, week 3

- **Risk**: Complex mapper interactions causing bugs
- **Mitigation**: Extensive test coverage and isolated mapper design

- **Risk**: UI/CLI configuration incompatibility
- **Mitigation**: Shared JSON schema and validation from Phase 2

### Timeline Risks
- **Risk**: Scope creep in mapper development
- **Mitigation**: Focus on 25 most-used mappers, add others post-launch

- **Risk**: UI complexity overwhelming timeline
- **Mitigation**: Start with basic canvas, enhance incrementally

---

## Success Criteria

### Phase 1 Success
- Validation tool in daily use
- Identifies 95%+ of data issues
- Reduces manual audit time by 80%

### Phase 2 Success  
- Successfully migrates production data
- Zero data loss in migrations
- 10x faster than manual migration

### Phase 3 Success
- Non-developers creating configurations
- 50% reduction in configuration time
- Zero training required for basic use

---

This phased approach ensures each release provides immediate, production-ready value while building toward the complete system. Each phase can stand alone but works better together, creating a powerful ETL ecosystem accessible to all users.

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

# Part 13: AI-Powered Configuration Generation

## Overview

The ETL system can leverage Large Language Models (LLMs) like ChatGPT or Claude to automatically analyze source and destination schemas, then generate optimal ETL configurations. This dramatically reduces the time needed to set up complex migrations from hours to minutes.

## AI Integration Architecture

```mermaid
graph TD
    subgraph "AI Configuration Pipeline"
        A[Source Data Upload] --> B[Schema Analysis]
        B --> C[Data Sampling]
        C --> D[LLM Processing]
        D --> E[Configuration Generation]
        E --> F[Validation & Testing]
        F --> G[Human Review]
        G --> H[Final Configuration]
    end
    
    subgraph "LLM Analysis Components"
        D --> D1[Pattern Recognition]
        D --> D2[Type Inference]
        D --> D3[Relationship Detection]
        D --> D4[Transformation Planning]
    end
```

## AI Analysis Workflow

### Step 1: Data Collection and Preparation

```typescript
interface AIAnalysisRequest {
  sourceData: {
    type: 'xlsx' | 'csv' | 'json';
    samples: DataSample[];  // First 100-1000 rows
    schema: SchemaInfo;      // Column names, detected types
    statistics: DataStats;   // Min/max, nulls, patterns
  };
  destinationSchema: {
    tables: TableDefinition[];
    relationships: ForeignKeyDef[];
    constraints: Constraint[];
  };
  businessContext: {
    domain: string;  // e.g., "e-commerce", "booking system"
    description: string;
    requirements: string[];
    examples?: PreviousMapping[];
  };
}
```

### Step 2: LLM Prompt Engineering

```typescript
class AIConfigurationGenerator {
  async generatePrompt(request: AIAnalysisRequest): Promise<string> {
    return `
      You are an ETL configuration expert. Analyze the following source data and destination schema to create an optimal ETL configuration.
      
      SOURCE DATA ANALYSIS:
      ${this.formatSourceAnalysis(request.sourceData)}
      
      DESTINATION SCHEMA:
      ${this.formatDestinationSchema(request.destinationSchema)}
      
      BUSINESS CONTEXT:
      Domain: ${request.businessContext.domain}
      Description: ${request.businessContext.description}
      
      Please generate a complete ETL configuration that:
      1. Maps source fields to destination fields
      2. Identifies required transformations
      3. Suggests appropriate validators
      4. Determines optimal stage sequencing
      5. Handles foreign key relationships
      6. Includes data quality checks
      
      Output the configuration in the standard JSON format with explanations for each decision.
    `;
  }
}
```

### Step 3: AI-Generated Configuration Example

```json
{
  "aiMetadata": {
    "generatedBy": "Claude-3",
    "confidence": 0.92,
    "timestamp": "2024-03-15T10:00:00Z",
    "analysisNotes": [
      "Detected customer data with email validation requirements",
      "Identified date format inconsistencies requiring transformation",
      "Found foreign key relationships requiring staged import",
      "Detected currency values needing conversion"
    ]
  },
  "suggestedConfiguration": {
    "project": {
      "name": "AI-Generated Booking Migration",
      "stages": [
        {
          "id": "stage_1_reference_data",
          "name": "Import Reference Data",
          "aiReasoning": "Import lookup tables first to establish foreign key targets",
          "confidence": 0.95,
          "chains": [
            {
              "id": "venue_import",
              "sourceField": "venue_name",
              "destinationField": "venues.name",
              "aiSuggestion": "Direct mapping with validation",
              "mappers": [
                {
                  "type": "trim",
                  "aiReason": "Remove whitespace detected in 23% of samples"
                },
                {
                  "type": "titleCase",
                  "aiReason": "Inconsistent capitalization detected"
                },
                {
                  "type": "uniqueValidator",
                  "aiReason": "Venue names should be unique"
                }
              ]
            }
          ]
        },
        {
          "id": "stage_2_customers",
          "name": "Import Customers",
          "aiReasoning": "Customer data has no dependencies and high data quality",
          "confidence": 0.88,
          "chains": [
            {
              "id": "customer_email_chain",
              "sourceField": "Email_Address",
              "destinationField": "customers.email",
              "aiSuggestion": "Email format validation critical",
              "confidence": 0.94,
              "mappers": [
                {
                  "type": "lowercase",
                  "aiReason": "Mixed case emails detected, standardize to lowercase"
                },
                {
                  "type": "trim",
                  "aiReason": "Leading/trailing spaces found in 5% of samples"
                },
                {
                  "type": "emailValidator",
                  "aiReason": "Invalid email patterns detected in sample data"
                },
                {
                  "type": "duplicateChecker",
                  "aiReason": "Email should be unique per customer"
                }
              ]
            },
            {
              "id": "customer_name_split",
              "sourceField": "Full_Name",
              "aiSuggestion": "Split into first/last names",
              "confidence": 0.82,
              "detectedPattern": "FirstName LastName in 94% of samples",
              "mappers": [
                {
                  "type": "splitter",
                  "config": {
                    "delimiter": " ",
                    "outputs": ["firstName", "lastName"]
                  },
                  "aiReason": "Destination has separate name fields"
                },
                {
                  "type": "titleCase",
                  "input": "firstName",
                  "destinationField": "customers.first_name",
                  "aiReason": "Standardize name capitalization"
                },
                {
                  "type": "titleCase",
                  "input": "lastName",
                  "destinationField": "customers.last_name",
                  "aiReason": "Standardize name capitalization"
                }
              ],
              "aiWarning": "6% of names don't follow pattern - may need manual review"
            },
            {
              "id": "customer_date_conversion",
              "sourceField": "Join_Date",
              "destinationField": "customers.created_at",
              "aiSuggestion": "Date format conversion required",
              "detectedFormat": "MM/DD/YYYY",
              "targetFormat": "YYYY-MM-DD",
              "mappers": [
                {
                  "type": "dateParser",
                  "config": {
                    "inputFormat": "MM/DD/YYYY",
                    "outputFormat": "YYYY-MM-DD"
                  },
                  "aiReason": "Convert US date format to ISO format"
                },
                {
                  "type": "dateValidator",
                  "config": {
                    "minDate": "2010-01-01",
                    "maxDate": "2024-12-31"
                  },
                  "aiReason": "Detected outlier dates that need validation"
                }
              ]
            }
          ]
        },
        {
          "id": "stage_3_orders",
          "name": "Import Orders",
          "aiReasoning": "Orders depend on customers, must run after stage 2",
          "dependsOn": ["stage_2_customers"],
          "confidence": 0.91,
          "chains": [
            {
              "id": "order_customer_link",
              "sourceField": "Customer_Email",
              "destinationField": "orders.customer_id",
              "aiSuggestion": "Lookup customer by email",
              "confidence": 0.89,
              "mappers": [
                {
                  "type": "lowercase",
                  "aiReason": "Normalize for lookup"
                },
                {
                  "type": "etlIdLookup",
                  "config": {
                    "lookupTable": "customers",
                    "lookupField": "email",
                    "returnField": "id"
                  },
                  "aiReason": "Convert email to customer ID foreign key"
                }
              ]
            },
            {
              "id": "order_amount_processing",
              "sourceField": "Order_Total",
              "destinationField": "orders.amount",
              "aiSuggestion": "Currency conversion and validation",
              "detectedIssues": [
                "Currency symbols present",
                "Comma thousands separator",
                "Some negative values"
              ],
              "mappers": [
                {
                  "type": "regexReplace",
                  "config": {
                    "pattern": "[£$€,]",
                    "replacement": ""
                  },
                  "aiReason": "Remove currency symbols and formatting"
                },
                {
                  "type": "stringToNumber",
                  "aiReason": "Convert to numeric type"
                },
                {
                  "type": "numericValidator",
                  "config": {
                    "min": 0,
                    "max": 100000
                  },
                  "aiReason": "Validate amount is within expected range"
                }
              ]
            }
          ]
        }
      ]
    }
  },
  "aiRecommendations": {
    "dataQuality": [
      {
        "issue": "Missing values",
        "fields": ["phone", "address"],
        "suggestion": "Add default value mappers or make fields nullable",
        "severity": "medium"
      },
      {
        "issue": "Inconsistent date formats",
        "fields": ["Join_Date", "Last_Login"],
        "suggestion": "Standardize all dates to ISO format",
        "severity": "high"
      }
    ],
    "performance": [
      {
        "suggestion": "Enable batch processing for customer import",
        "reason": "Large dataset (50k+ records) detected",
        "estimatedImprovement": "3x faster"
      },
      {
        "suggestion": "Add caching for API lookups",
        "reason": "Repeated values detected in venue lookups"
      }
    ],
    "validation": [
      {
        "field": "email",
        "suggestion": "Run pre-validation to identify all invalid emails",
        "reason": "Sample shows 2.3% invalid email formats"
      }
    ],
    "alternativeApproaches": [
      {
        "current": "Split full name into first/last",
        "alternative": "Keep as single field",
        "tradeoff": "Simpler but less flexible for searching",
        "confidence": 0.65
      }
    ]
  }
}
```

## AI Learning and Improvement

### Feedback Loop Architecture

```mermaid
graph LR
    subgraph "Continuous Learning"
        A[Initial AI Config] --> B[Human Review]
        B --> C[Corrections]
        C --> D[Training Data]
        D --> E[Model Fine-tuning]
        E --> F[Improved Suggestions]
        F --> A
    end
```

### Training Data Collection

```typescript
interface AITrainingData {
  originalSuggestion: Configuration;
  humanCorrections: Correction[];
  executionResults: ExecutionResult;
  performanceMetrics: Metrics;
  
  // Feedback for learning
  feedback: {
    accuracy: number;  // 0-1 score
    completeness: number;
    correctTransformations: string[];
    incorrectTransformations: string[];
    missedTransformations: string[];
  };
}
```

## AI Integration APIs

### 1. Schema Analysis Endpoint

```typescript
POST /api/ai/analyze-schema
{
  "sourceFiles": ["customers.xlsx", "orders.csv"],
  "destinationSchema": "schema.json",
  "options": {
    "sampleSize": 1000,
    "includeStatistics": true,
    "detectRelationships": true
  }
}

Response:
{
  "analysis": {
    "detectedEntities": ["customers", "orders", "products"],
    "relationships": [
      {
        "from": "orders.customer_email",
        "to": "customers.email",
        "type": "foreign_key",
        "confidence": 0.92
      }
    ],
    "dataQualityIssues": [...],
    "transformationRequirements": [...]
  }
}
```

### 2. Configuration Generation Endpoint

```typescript
POST /api/ai/generate-config
{
  "analysisId": "analysis_123",
  "model": "claude-3-opus",
  "options": {
    "optimizeFor": "accuracy",  // or "speed", "completeness"
    "includeExplanations": true,
    "generateAlternatives": true
  }
}

Response:
{
  "configurationId": "config_456",
  "primarySuggestion": {...},
  "alternatives": [...],
  "confidence": 0.88,
  "explanations": {...}
}
```

### 3. Configuration Validation Endpoint

```typescript
POST /api/ai/validate-config
{
  "configurationId": "config_456",
  "testData": "sample_data.csv",
  "validationLevel": "comprehensive"
}

Response:
{
  "valid": true,
  "issues": [],
  "suggestions": [...],
  "testResults": {...}
}
```

## AI Model Selection and Optimization

### Suitable LLM Models

1. **Claude (Anthropic)**
   - Excellent for complex reasoning about data relationships
   - Strong at understanding business context
   - Good at explaining decisions

2. **GPT-4 (OpenAI)**
   - Broad knowledge of data formats
   - Good at pattern recognition
   - Strong code generation for custom mappers

3. **Specialized Models**
   - Fine-tuned models on ETL configurations
   - Domain-specific models (e.g., healthcare, finance)
   - Local models for sensitive data

### Prompt Optimization Strategies

```typescript
class PromptOptimizer {
  // Include examples of successful mappings
  addFewShotExamples(prompt: string, examples: Example[]): string {
    return `${prompt}\n\nSuccessful mapping examples:\n${examples}`;
  }
  
  // Add constraints and requirements
  addConstraints(prompt: string, constraints: Constraint[]): string {
    return `${prompt}\n\nConstraints:\n${constraints}`;
  }
  
  // Include domain-specific knowledge
  addDomainContext(prompt: string, domain: string): string {
    const domainKnowledge = this.getDomainKnowledge(domain);
    return `${prompt}\n\nDomain context:\n${domainKnowledge}`;
  }
}
```

## Implementation Roadmap

### Phase 1: Basic Integration (Week 1-2)
- Integrate LLM API
- Basic schema analysis
- Simple field mapping suggestions

### Phase 2: Advanced Analysis (Week 3-4)
- Pattern detection
- Relationship inference
- Transformation suggestions

### Phase 3: Learning System (Week 5-6)
- Feedback collection
- Model fine-tuning
- Confidence scoring

### Phase 4: Production Ready (Week 7-8)
- UI integration
- Batch processing
- Performance optimization

## Security and Privacy Considerations

```typescript
class AISecurityManager {
  // Sanitize sensitive data before sending to LLM
  sanitizeData(data: any): any {
    return {
      ...data,
      pii: this.maskPII(data),
      credentials: this.removeCredentials(data),
      sensitive: this.hashSensitive(data)
    };
  }
  
  // Use local models for sensitive data
  async processSecurely(data: any): Promise<Configuration> {
    if (this.containsSensitiveData(data)) {
      return this.useLocalModel(data);
    }
    return this.useCloudModel(this.sanitizeData(data));
  }
}
```

---

# Part 14: Execution Results and Error Reporting

<img width="865" height="574" alt="image" src="https://github.com/user-attachments/assets/12c8d6ea-14f7-4274-a44b-4404d2c8329d" />

## JSON Output Examples

### Successful Execution Output

```json
{
  "executionId": "exec_20240315_142305",
  "projectId": "concert-booking-migration",
  "mode": "live",
  "status": "success",
  "startTime": "2024-03-15T14:23:05.000Z",
  "endTime": "2024-03-15T14:28:42.000Z",
  "duration": "5m 37s",
  "summary": {
    "totalRecordsProcessed": 125432,
    "totalRecordsWritten": 125432,
    "totalRecordsFiltered": 8921,
    "totalRecordsErrored": 0,
    "totalStages": 6,
    "completedStages": 6,
    "failedStages": 0
  },
  "stages": [
    {
      "stageId": "stage_1_customers",
      "stageName": "Customer Import",
      "status": "success",
      "startTime": "2024-03-15T14:23:05.000Z",
      "endTime": "2024-03-15T14:25:18.000Z",
      "recordsProcessed": 45000,
      "recordsWritten": 45000,
      "recordsFiltered": 3421,
      "chains": [
        {
          "chainId": "customer_email_chain",
          "chainName": "Process Customer Emails",
          "status": "success",
          "recordsProcessed": 45000,
          "mapperResults": [
            {
              "mapperId": "date_filter_1",
              "mapperType": "dateFilter",
              "status": "success",
              "recordsIn": 48421,
              "recordsOut": 45000,
              "recordsFiltered": 3421,
              "filterDetails": {
                "condition": "createdAt > 2020-01-01",
                "filteredRecords": [
                  {
                    "rowNumber": 12,
                    "reason": "createdAt: 2019-12-15 before cutoff"
                  },
                  {
                    "rowNumber": 45,
                    "reason": "createdAt: 2019-08-22 before cutoff"
                  }
                ]
              }
            },
            {
              "mapperId": "lowercase_1",
              "mapperType": "lowercase",
              "status": "success",
              "recordsProcessed": 45000,
              "transformations": 45000
            },
            {
              "mapperId": "email_validator_1",
              "mapperType": "emailValidator",
              "status": "success",
              "recordsProcessed": 45000,
              "validationsPassed": 45000,
              "validationsFailed": 0
            }
          ]
        }
      ]
    },
    {
      "stageId": "stage_2_orders",
      "stageName": "Order Import",
      "status": "success",
      "startTime": "2024-03-15T14:25:18.000Z",
      "endTime": "2024-03-15T14:28:42.000Z",
      "recordsProcessed": 80432,
      "recordsWritten": 80432,
      "recordsFiltered": 5500,
      "aggregations": [
        {
          "aggregatorId": "max_order_id",
          "type": "max",
          "result": 99999,
          "executionTime": "0.342s"
        },
        {
          "aggregatorId": "avg_order_value",
          "type": "avg",
          "result": 156.78,
          "executionTime": "0.521s"
        }
      ]
    }
  ],
  "performance": {
    "avgRecordsPerSecond": 372.4,
    "peakMemoryUsage": "1.2GB",
    "totalApiCalls": 45000,
    "apiCallsSucceeded": 45000,
    "apiCallsFailed": 0,
    "cacheHitRate": "87%"
  }
}
```

### Failed Execution with Errors

```json
{
  "executionId": "exec_20240315_153021",
  "projectId": "concert-booking-migration",
  "mode": "test",
  "status": "failed",
  "startTime": "2024-03-15T15:30:21.000Z",
  "endTime": "2024-03-15T15:31:45.000Z",
  "duration": "1m 24s",
  "summary": {
    "totalRecordsProcessed": 12543,
    "totalRecordsWritten": 11234,
    "totalRecordsFiltered": 892,
    "totalRecordsErrored": 417,
    "totalStages": 6,
    "completedStages": 1,
    "failedStages": 1,
    "skippedStages": 4
  },
  "stages": [
    {
      "stageId": "stage_1_customers",
      "stageName": "Customer Import",
      "status": "completed_with_errors",
      "startTime": "2024-03-15T15:30:21.000Z",
      "endTime": "2024-03-15T15:30:58.000Z",
      "recordsProcessed": 5234,
      "recordsWritten": 4901,
      "recordsErrored": 333,
      "chains": [
        {
          "chainId": "customer_email_chain",
          "chainName": "Process Customer Emails",
          "status": "partial_failure",
          "recordsProcessed": 5234,
          "recordsErrored": 333,
          "mapperResults": [
            {
              "mapperId": "date_filter_1",
              "mapperType": "dateFilter",
              "status": "success",
              "recordsIn": 6126,
              "recordsOut": 5234,
              "recordsFiltered": 892,
              "filterDetails": {
                "condition": "createdAt > 2020-01-01",
                "summary": "Filtered 892 records before cutoff date"
              }
            },
            {
              "mapperId": "email_validator_1",
              "mapperType": "emailValidator",
              "status": "partial_failure",
              "recordsProcessed": 5234,
              "validationsPassed": 4901,
              "validationsFailed": 333,
              "errors": [
                {
                  "rowNumber": 15,
                  "sourceValue": "john.doe@",
                  "errorType": "VALIDATION_ERROR",
                  "message": "Invalid email format: missing domain",
                  "severity": "error",
                  "field": "email",
                  "suggestion": "Add domain to email address"
                },
                {
                  "rowNumber": 42,
                  "sourceValue": "jane@company",
                  "errorType": "VALIDATION_ERROR",
                  "message": "Invalid email format: missing top-level domain",
                  "severity": "error",
                  "field": "email",
                  "suggestion": "Email should include .com, .org, etc."
                },
                {
                  "rowNumber": 156,
                  "sourceValue": "@example.com",
                  "errorType": "VALIDATION_ERROR",
                  "message": "Invalid email format: missing local part",
                  "severity": "error",
                  "field": "email",
                  "suggestion": "Add username before @ symbol"
                },
                {
                  "rowNumber": 203,
                  "sourceValue": "user name@example.com",
                  "errorType": "VALIDATION_ERROR",
                  "message": "Invalid email format: spaces not allowed",
                  "severity": "error",
                  "field": "email",
                  "suggestion": "Remove spaces from email address"
                }
              ],
              "errorSummary": {
                "totalErrors": 333,
                "errorsByType": {
                  "missing_domain": 89,
                  "missing_tld": 124,
                  "missing_local": 45,
                  "invalid_characters": 75
                },
                "samplesShown": 4,
                "downloadFullReport": "/api/reports/exec_20240315_153021/email_errors.csv"
              }
            }
          ]
        }
      ]
    },
    {
      "stageId": "stage_2_orders",
      "stageName": "Order Import",
      "status": "failed",
      "startTime": "2024-03-15T15:30:58.000Z",
      "endTime": "2024-03-15T15:31:45.000Z",
      "recordsProcessed": 7309,
      "recordsWritten": 6333,
      "recordsErrored": 84,
      "recordsFiltered": 892,
      "chains": [
        {
          "chainId": "order_enrichment_chain",
          "chainName": "Enrich Order Data",
          "status": "failed",
          "recordsProcessed": 7309,
          "recordsErrored": 84,
          "fatalError": true,
          "mapperResults": [
            {
              "mapperId": "amount_filter_1",
              "mapperType": "numericFilter",
              "status": "success",
              "recordsIn": 8201,
              "recordsOut": 7309,
              "recordsFiltered": 892,
              "filterDetails": {
                "condition": "amount >= 10 AND amount <= 100000",
                "filteredReasons": {
                  "below_minimum": 856,
                  "above_maximum": 36
                }
              }
            },
            {
              "mapperId": "api_hydrator_1",
              "mapperType": "apiHydrator",
              "status": "failed",
              "recordsProcessed": 7309,
              "recordsSucceeded": 6333,
              "recordsFailed": 84,
              "apiErrors": [
                {
                  "rowNumber": 234,
                  "orderId": "ORD_12345",
                  "errorType": "API_ERROR",
                  "httpStatus": 404,
                  "message": "Payment record not found",
                  "endpoint": "/api/payments/ORD_12345",
                  "timestamp": "2024-03-15T15:31:12.000Z",
                  "retryAttempts": 3
                },
                {
                  "rowNumber": 567,
                  "orderId": "ORD_23456",
                  "errorType": "API_TIMEOUT",
                  "message": "Request timeout after 30 seconds",
                  "endpoint": "/api/payments/ORD_23456",
                  "timestamp": "2024-03-15T15:31:28.000Z",
                  "retryAttempts": 3
                },
                {
                  "rowNumber": 1024,
                  "orderId": "ORD_34567",
                  "errorType": "API_RATE_LIMIT",
                  "httpStatus": 429,
                  "message": "Rate limit exceeded",
                  "endpoint": "/api/payments/ORD_34567",
                  "timestamp": "2024-03-15T15:31:35.000Z",
                  "retryAfter": "60 seconds"
                }
              ],
              "apiSummary": {
                "totalCalls": 7309,
                "successfulCalls": 6333,
                "failedCalls": 84,
                "criticalFailure": true,
                "failureRate": "1.15%",
                "avgResponseTime": "342ms",
                "errorBreakdown": {
                  "404_not_found": 45,
                  "timeout": 23,
                  "429_rate_limit": 10,
                  "500_server_error": 6
                }
              },
              "criticalError": {
                "type": "API_SERVICE_DEGRADATION",
                "message": "API service experiencing high error rate",
                "recommendation": "Pause execution and check API service health",
                "autoRetry": false
              }
            }
          ]
        },
        {
          "chainId": "order_customer_link_chain",
          "chainName": "Link Orders to Customers",
          "status": "failed",
          "recordsProcessed": 892,
          "recordsErrored": 892,
          "mapperResults": [
            {
              "mapperId": "etl_lookup_1",
              "mapperType": "etlIdLookup",
              "status": "failed",
              "recordsProcessed": 892,
              "recordsFailed": 892,
              "errors": [
                {
                  "errorType": "FOREIGN_KEY_ERROR",
                  "message": "Cannot resolve customer reference - Stage 1 had errors",
                  "affectedRecords": 892,
                  "severity": "critical",
                  "suggestion": "Fix customer import errors before proceeding with orders"
                }
              ]
            }
          ]
        }
      ],
      "stageError": {
        "type": "STAGE_CRITICAL_FAILURE",
        "message": "Stage failed due to critical errors in API hydration and foreign key resolution",
        "canContinue": false,
        "rollbackInitiated": true,
        "rollbackStatus": "completed"
      }
    },
    {
      "stageId": "stage_3_tickets",
      "stageName": "Ticket Import",
      "status": "skipped",
      "reason": "Dependency stage 'stage_2_orders' failed",
      "skippedChains": 3
    }
  ],
  "errorSummary": {
    "totalErrors": 417,
    "criticalErrors": 1,
    "validationErrors": 333,
    "apiErrors": 84,
    "errorsByStage": {
      "stage_1_customers": 333,
      "stage_2_orders": 84
    },
    "errorsBySeverity": {
      "critical": 1,
      "error": 416,
      "warning": 0
    },
    "topErrors": [
      {
        "type": "VALIDATION_ERROR",
        "field": "email",
        "count": 333,
        "percentage": "79.86%"
      },
      {
        "type": "API_ERROR",
        "endpoint": "/api/payments",
        "count": 84,
        "percentage": "20.14%"
      }
    ],
    "recommendations": [
      "Fix email validation errors in source data",
      "Check API service health and retry",
      "Consider implementing fallback values for missing API data",
      "Run validation-only pass before full migration"
    ]
  },
  "performance": {
    "avgRecordsPerSecond": 149.2,
    "peakMemoryUsage": "892MB",
    "totalApiCalls": 7309,
    "apiCallsSucceeded": 6333,
    "apiCallsFailed": 976,
    "apiCallsTimedOut": 23,
    "cacheHitRate": "23%",
    "bottlenecks": [
      {
        "component": "API Hydrator",
        "avgResponseTime": "2.3s",
        "recommendation": "Increase batch size or implement caching"
      }
    ]
  },
  "outputFiles": {
    "successfulRecords": "/output/exec_20240315_153021/success.csv",
    "failedRecords": "/output/exec_20240315_153021/errors.csv",
    "filteredRecords": "/output/exec_20240315_153021/filtered.csv",
    "executionLog": "/logs/exec_20240315_153021.log",
    "errorReport": "/reports/exec_20240315_153021_errors.html"
  }
}
```

### Test Mode Execution with Mixed Results

```json
{
  "executionId": "exec_20240315_160000",
  "projectId": "concert-booking-migration",
  "mode": "test",
  "testConfig": {
    "sampleSize": 1000,
    "samplingMethod": "sequential",
    "stopOnError": false,
    "validateOnly": false
  },
  "status": "completed_with_warnings",
  "summary": {
    "totalRecordsProcessed": 1000,
    "totalRecordsWritten": 945,
    "totalRecordsFiltered": 42,
    "totalRecordsErrored": 13,
    "successRate": "94.5%"
  },
  "validationResults": {
    "preflightChecks": {
      "sourceConnectivity": "pass",
      "destinationConnectivity": "pass",
      "schemaValidation": "pass",
      "permissionCheck": "pass",
      "diskSpace": "pass",
      "apiHealth": "warning"
    },
    "dataQualityMetrics": {
      "nullValues": {
        "email": 23,
        "phone": 145,
        "address": 267
      },
      "duplicates": {
        "email": 12,
        "customerId": 0
      },
      "outliers": {
        "orderAmount": 3,
        "age": 7
      }
    }
  },
  "mapperPerformance": [
    {
      "mapperType": "dateFilter",
      "avgExecutionTime": "0.02ms",
      "recordsProcessed": 1000,
      "recordsFiltered": 42
    },
    {
      "mapperType": "emailValidator",
      "avgExecutionTime": "0.15ms",
      "recordsProcessed": 958,
      "validationsFailed": 13
    },
    {
      "mapperType": "apiHydrator",
      "avgExecutionTime": "125ms",
      "recordsProcessed": 945,
      "apiCallsMade": 945,
      "cacheHits": 234
    },
    {
      "mapperType": "aggregator",
      "executionTime": "342ms",
      "datasetSize": 50000,
      "aggregationType": "max",
      "result": 99999
    }
  ],
  "recommendations": {
    "critical": [],
    "warnings": [
      "API response time degraded by 40% compared to baseline",
      "13 email validation failures detected - review source data quality",
      "Consider adding default values for null phone numbers"
    ],
    "optimizations": [
      "Enable caching for API hydrator to improve performance",
      "Add batch processing for API calls",
      "Consider parallel processing for independent chains"
    ]
  }
}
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