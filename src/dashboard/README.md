# FinOps Dashboard: Operational & Cost Governance

## Overview

The **FinOps Dashboard** provides a unified platform for engineering leads and finance teams to monitor and optimize Databricks consumption. By leveraging Databricks system tables, the dashboard moves beyond basic billing to deliver granular insights into resource utilization, ownership, and cost attribution across the entire data platform estate.

### Key Highlights
- **Real-time Cost Visibility**: Track spending across all Databricks products and workspaces
- **Granular Attribution**: Understand who is running what workload and at what cost
- **Operational Insights**: Identify optimization opportunities and resource inefficiencies
- **Multi-tenant Support**: Full visibility across Dev, Stage, and Production environments

---

## Dashboard Sections

### 1. Overall Costing
**Purpose**: A high-level financial health check of the entire Databricks estate.

#### Key Metrics
- **Total Cost (USD)**: Aggregate spending across all products and workspaces
- **Total DBUs Consumed**: Total Databricks Units utilized
- **Daily Cost Trends**: Time-series analysis of spending patterns

#### Visualizations
- **Day-wise Cost Trends**: Line graph showing daily spending broken down by workspace
- **Product-wise Expenditure Distribution**: Pie chart showing cost allocation across billi products (Jobs, SQL, DLT, etc.)

#### Filters
- **Run Date**: Filter by custom date ranges (default: last 90 days)
- **Workspace**: Drill down to specific workspace environments
- **Billing Product**: Isolate costs by product category
- **Usage Unit**: View costs by DBU, API calls, or other metrics
- **Cluster Type**: Differentiate between Serverless and Interactive clusters
- **Entity Name**: Multi-select for specific databases, clusters, or pipelines

#### Insights Generated
- Identify immediate spikes in daily spending
- Understand which product categories drive the most cost
- Detect anomalies and cost variances month-over-month
- Allocate costs to teams and projects for chargeback models

---

### 2. Cluster Costing (Compute Efficiency)
**Purpose**: Deep dive into cluster-level resource consumption—the "Workhorse" of the platform.

#### Key Metrics
- **Total Cluster Activities**: Count of cluster startup/shutdown events
- **Cost in USD**: Aggregate cluster-related expenses
- **DBX Units Consumed**: Direct DBU consumption by clusters
- **Cluster Uptime**: Duration of active cluster sessions

#### Visualizations
- **SKU-wise Costing**: Pie chart showing cost breakdown by VM type or Databricks tier (e.g., Standard, High Concurrency)
- **Workspace-wise Costing**: Identifies which environment (Dev vs. Prod) consumes the most resources
- **Day-wise Costing Bar Graph**: Multi-series bar chart showing daily cluster costs per workspace

#### Tag Filtering
- **Tag-based Filters**: Drill down by custom cluster tags (e.g., team, project, cost center)
- **User-prefixed Tags**: Filter by user-assigned metadata for granular analysis

#### Value Drivers
- Identify "zombie" clusters that run without active workloads
- Detect oversized compute environments wasting resources
- Right-size cluster configurations based on actual demand
- Track cost trends for chargeback and budget planning

#### Insights
- Compare cost efficiency across environments
- Identify clusters with high uptime but low utilization
- Prioritize consolidation opportunities to reduce operational overhead

---

### 3. Pipeline Tracking (Delta Live Tables - DLT)
**Purpose**: Monitor the health, performance, and cost impact of DLT pipelines.

#### Key Metrics
- **Total Distinct Pipelines**: Count of unique pipeline definitions
- **Total Pipeline Runs**: Aggregate execution count across all pipelines
- **Total Pipeline-specific Spend**: Cost attribution directly to DLT operations

#### Visualizations
- **Pipeline Run Count Distribution**: Pie chart showing workload distribution across pipelines
- **Detailed Pipeline Table**: Row-level visibility of:
  - Pipeline ID and Name
  - Associated SKUs and billing dimensions
  - Run counts and execution patterns
  - Cost attribution per pipeline
  - Last modified timestamps and ownership

#### Filters
- **Run Date Range**: Analyze historical trends or recent performance
- **Workspace**: Filter to specific workspace deployments
- **Tag-based Drilling**: Break down pipelines by team or project tags

#### Use Cases
- Track DLT adoption and scaling across the organization
- Identify cost-intensive pipelines for optimization
- Monitor pipeline failure rates and SLA compliance
- Allocate infrastructure costs to business units

#### Insights
- Baseline DLT performance and cost metrics
- Compare pipeline efficiency across environments
- Forecast scaling costs for new pipeline deployments

---

### 4. Jobs Tracking & Job Details
**Status**: Framework established; comprehensive visualizations pending data source permissions and configuration updates.

#### Jobs Tracking Tab
**Planned Capabilities**:
- High-level summary of job execution patterns
- **Success/Failure Rates**: Distribution of job outcomes
- **Total Runs**: Aggregate count of job executions
- **Aggregate Job Spend**: Cost attribution at job level

#### Job Details Tab
**Planned Capabilities**:
- Granular row-level history of specific Job IDs
- Ownership and creator attribution
- Execution timestamps and runtimes
- Failed job diagnostics and root cause analysis
- Associated workspace and cluster information

#### Expected Visuals
- Success/Failure breakdown by job
- Daily job run frequency trends
- Failed job details table with error codes
- Job cost distribution across workspaces

#### Value
- Enable automated workflow optimization
- Identify unreliable or inefficient jobs
- Right-size compute allocation for batch workloads
- Implement cost governance for scheduled jobs

---

### 5. DBX Optimization Cost (Predictive Savings)
**Purpose**: Tracks the impact and ROI of Databricks Predictive Optimization features—validating cost savings from auto-tuning.

#### Key Metrics
- **Total Optimization Activities**: Count of auto-optimization operations triggered
- **Cost Impact (USD)**: Direct spend on predictive optimization operations
- **DBX Units Consumed**: DBU attribution for optimization tasks

#### Visualizations
- **Operation-wise Costing**: Pie chart showing cost breakdown by operation type:
  - Automated ANALYZE operations
  - Automated CLUSTERING tasks
  - Index optimization activities
- **Workspace-wise Costing**: Pie chart identifying which workspaces benefit most from optimization
- **Day-wise Costing Double Bar Graph**: Compares optimization costs across workspaces over time

#### Filters
- **Run Date**: Track optimization trends over time
- **Workspace Name**: Isolate workspace-specific optimization spend

#### Value Drivers
- ROI validation for enabling auto-optimization features
- Identify workspaces where optimization delivers the highest value
- Forecast cost savings from predictive optimization initiatives
- Justify infrastructure investment for AI-driven optimization

#### Insights
- Measure storage efficiency gains from automated clustering
- Track metadata optimization costs vs. query performance improvements
- Monitor adoption of predictive features across the organization

---

### 6. SQL Queries Usage (Compute & Persona Analysis)
**Purpose**: Analyze Serverless and Classic SQL Warehouse consumption patterns and user behavior.

#### Key Metrics
- **Total Activities**: Count of executed queries
- **Unique Users**: Distinct users running SQL workloads
- **Failed Queries**: Count of query failures (errors, timeouts, cancellations)

#### Visualizations
- **User-wise Count**: Horizontal bar chart ranking "Power Users" by query count
  - Identifies high-volume users
  - Detects potentially inefficient query patterns
  - Helps with right-sizing warehouse capacity
- **Workspace-wise Query Count**: Pie chart showing query distribution across workspaces
- **Compute-wise Distribution**: Shows usage split between Serverless SQL and Classic SQL Warehouses
- **Day-wise Query Count**: Bar chart showing peak analyst activity periods
- **User-wise Query Efficiency**: Tracks failed query rates by user for coaching opportunities

#### Tag Filtering
- **Tag-based Drilling**: Filter queries by team, project, or cost center
- **User-prefixed Tags**: Drill down by user-assigned metadata

#### Filters
- **Run Date**: Analyze historical usage trends
- **Workspace Name**: Isolate workspace-specific patterns
- **Usage Unit**: Differentiate between DBU and other billing dimensions

#### Use Cases
- Right-size SQL warehouses based on concurrency and resource demand
- Identify high-concurrency periods for capacity planning
- Detect query inefficiencies (full table scans, runaway queries)
- Chargeback SQL compute to teams based on usage
- Optimize warehouse scaling policies

#### Insights
- Baseline Power User demand patterns
- Forecast warehouse requirements for business growth
- Identify training opportunities for inefficient users
- Monitor warehouse utilization vs. provisioned capacity

---

## Global Filters

All dashboard sections share a **Global Filters** page for consistent filtering across tabs:

- **Workspace Selection**: Define the workspace context for all visualizations
- **Additional Context Filters**: Custom filters for organization-specific dimensions

---

## Key Features

### 1. **Multi-workspace Support**
- Single pane of glass for all Databricks workspaces
- Workspace-aware cost allocation and filtering
- Environment-specific (Dev/Stage/Prod) tracking

### 2. **Tag-based Drill-down**
- Custom clustering tags enable granular analysis
- User-prefixed tags support team/project-level attribution
- Flexible tagging strategy for chargeback models

### 3. **Time-series Analysis**
- Day-wise cost trends for anomaly detection
- 90-day rolling windows for trend analysis
- Configurable date ranges for custom reporting periods

### 4. **System Table Integration**
- Leverages Databricks system tables (`system.lakeflow.*`) for authoritative data
- Real-time data collection without custom instrumentation
- No performance impact on production workloads

### 5. **Role-based Access**
- Finance teams access overall cost summaries
- Engineering leads drill into resource efficiency metrics
- Team leads track project-specific spend via tags

---

## Getting Started

### Prerequisites
- Access to Databricks workspace with appropriate permissions
- System tables enabled (`system.lakeflow.*`)
- Workspace service principal configured for dashboard data source

### Viewing the Dashboard
1. Navigate to the dashboard in Databricks Workspace
2. Use the **Global Filters** page to select workspace context
3. Explore individual tabs based on your analysis needs:
   - **Finance Teams**: Start with "Overall Costing"
   - **Compute Teams**: Start with "Cluster Costing"
   - **Data Engineers**: Start with "Pipeline Tracking"
   - **SQL Users**: Start with "SQL Queries Usage"

### Configuring Filters
- **Date Range**: Adjust the "Run Date" filter to analyze specific periods
- **Workspace**: Select from available workspaces or leave blank for global view
- **Custom Filters**: Use tag-based filters (available on Cluster Costing and Pipeline Tracking)

### Common Use Cases

#### Monthly Cost Review
1. Open "Overall Costing" tab
2. Set Run Date to the previous month
3. Review "Total Cost" and "Day-wise Cost" trend
4. Drill into "Product-wise Expenditure" for category breakdown

#### Cluster Optimization
1. Open "Cluster Costing" tab
2. Filter by Workspace (e.g., "DEV Workspace")
3. Review "SKU-wise Costing" and identify expensive VMs
4. Check "Day-wise Costing" for consistent idle clusters

#### Pipeline Health Check
1. Open "Pipeline Tracking" tab
2. Set date range to current week
3. Review "Pipeline Run Count" for execution patterns
4. Sort "Pipeline Details" table by cost to identify high-spend pipelines

#### SQL Warehouse Right-sizing
1. Open "SQL Queries Usage" tab
2. Review "Unique Users" and "Day-wise Query Count" for concurrency
3. Identify peak usage periods
4. Compare actual usage to provisioned warehouse size

---

## Data Sources

### Primary Tables
- `system.lakeflow.billing_usage`: Billing dimensions and usage metrics
- `system.lakeflow.jobs`: Job metadata and execution history
- `system.lakeflow.pipelines`: Delta Live Tables pipeline definitions
- `system.lakeflow.compute_clusters`: Cluster metadata and tags
- `system.lakeflow.query_history`: SQL query execution logs
- `system.lakeflow.served_entities`: Model serving endpoints
- `system.lakeflow.endpoint_usage`: Endpoint request telemetry
- `system.lakeflow.list_prices`: SKU-to-price mappings

### Refresh Frequency
- Billing data: Updated daily (typically within 24 hours)
- System tables: Real-time collection with 15-minute latency
- Pricing data: Updated whenever Databricks modifies list prices

### Data Retention
- Rolling 90-day window for cost analysis
- Full historical retention of job and pipeline metadata
- Query history retained per workspace retention policies

---

## Customization & Maintenance

### Extending the Dashboard
- Create workspace-specific dashboards by filtering to individual workspaces
- Add custom filters by modifying system table queries
- Create team-specific views using tag-based drilling

### Modifying Queries
- Edit dataset queries in the dashboard editor to add dimensions
- Update workspace ID mappings in CASE statements for naming
- Adjust date ranges in queries to extend historical analysis beyond 90 days

### Adding New Sections
- New visualizations can be created by creating additional datasets
- Link to billing or system tables following existing query patterns
- Reuse global filters to maintain consistency

---

**Last Updated**: March 27, 2026  
**Dashboard File**: `FinOps Dashboard with Alerting Automated.lvdash.json`
